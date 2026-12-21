// Copyright 2026 EmeraldPay Ltd
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! In-memory caching layer for blockchain data.
//!
//! [`Caches`] coordinates the per-chain caches:
//! - **block by hash** — stores [`BlockContainer`] data keyed by hash
//! - **height → hash** — maps block heights to their hashes (detects reorgs)
//! - **hash → height** — reverse lookup from hash to height
//! - **tx by hash** — stores [`TxContainer`] data keyed by transaction hash
//! - **txs by block** — the transactions of the blocks that aren't known to be
//!   on the chain, available only as a part of their block
//! - **receipt by hash** — receipt JSON for recent transactions, keyed by
//!   transaction hash
//!
//! When a block at an existing height is replaced (chain reorganization), the
//! previous block, its transactions, and their receipts are automatically
//! evicted. The same is for the blocks around it which aren't known to be on
//! the same chain, see [`ChainIndex`].

pub mod bitcoin_codec;
mod block_by_hash;
pub mod caching_head;
pub mod caching_upstream;
mod chain_index;
pub mod ethereum_codec;
pub mod ethereum_full_block;
mod height_by_hash;
mod height_cache;
mod receipt_by_hash;
pub mod redis_cache;
mod redis_proto;
mod tx_by_hash;
mod txs_by_block;

use crate::data::{BlockContainer, BlockId, TxContainer, TxId};
pub use bitcoin_codec::BitcoinCacheCodec;
use block_by_hash::BlockByHashCache;
pub use caching_head::CachingHead;
pub use caching_upstream::CachingUpstream;
pub use chain_index::{BlockRef, Suspension};
use chain_index::{ChainIndex, ChainUpdate};
pub use ethereum_codec::EthereumCacheCodec;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use receipt_by_hash::ReceiptByHashCache;
pub use redis_cache::RedisCache;
use std::hash::Hash;
use std::sync::Arc;
use tx_by_hash::TxByHashCache;
use txs_by_block::TxsByBlockCache;

/// A cache that keeps the most recent entries.
///
/// By default, `moka` admits a new entry to a full cache only if it's requested
/// more often than the old ones. But it's a new block that is going to be
/// requested, and it has no history yet.
fn recent_entries<K, V>(max_entries: u64) -> Cache<K, V>
where
    K: Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    Cache::builder()
        .max_capacity(max_entries)
        .eviction_policy(EvictionPolicy::lru())
        .build()
}

/// How a cached block was obtained — determines caching strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheTag {
    /// Latest data produced by the blockchain head. Cached only in memory
    /// because it may be replaced soon (e.g. by a reorg).
    Latest,
    /// Data explicitly requested by a client. Cached more aggressively — in
    /// memory and (when available) in Redis.
    ///
    /// Clients request blocks by hash, and nodes have also the blocks that were
    /// replaced by a reorg. So such a block isn't necessarily on the chain.
    Requested,
}

/// Central cache coordinator for blockchain block data.
///
/// Manages the in-memory caches and handles eviction on chain reorganizations.
/// Each blockchain (chain) should have its own `Caches` instance.
pub struct Caches {
    blocks_by_hash: BlockByHashCache,
    chain: ChainIndex,
    txs_by_hash: TxByHashCache,
    txs_by_block: TxsByBlockCache,
    receipts_by_hash: ReceiptByHashCache,
    redis: Option<RedisCache>,
}

impl Caches {
    pub fn new() -> Self {
        Self::with_redis(None)
    }

    /// Build the caches with an optional Redis storage extending the
    /// in-memory layer for `Requested`-tagged data.
    ///
    /// With Redis present, all writes and evictions spawn background tasks
    /// and so must happen inside a Tokio runtime.
    pub fn with_redis(redis: Option<RedisCache>) -> Self {
        Self {
            blocks_by_hash: BlockByHashCache::new(),
            chain: ChainIndex::new(),
            txs_by_hash: TxByHashCache::new(),
            txs_by_block: TxsByBlockCache::new(),
            receipts_by_hash: ReceiptByHashCache::new(),
            redis,
        }
    }

    /// Cache a block according to the given tag.
    ///
    /// - [`CacheTag::Latest`] — stores only in memory: head data is
    ///   short-lived (the next block or a reorg replaces it soon), not worth
    ///   the Redis round-trip.
    ///   If the height was already occupied by a different hash, the old block
    ///   is evicted (reorg handling).
    /// - [`CacheTag::Requested`] — stores in memory and in Redis, but only by
    ///   hash, see [`memoize_by_hash`](Self::memoize_by_hash).
    pub fn cache(&self, tag: CacheTag, block: BlockContainer) {
        match tag {
            CacheTag::Latest => {
                self.memoize_block(block);
            }
            CacheTag::Requested => {
                if let Some(redis) = &self.redis {
                    redis.write_block(block.clone());
                }
                self.memoize_by_hash(block);
            }
        }
    }

    /// Store a block, which is known to be on the chain, in all in-memory
    /// caches.
    ///
    /// If the height was already mapped to a different hash (reorg), the
    /// replaced block is evicted from the block-by-hash cache. The blocks around
    /// it are forgotten too, unless they are linked to this one.
    pub fn memoize_block(&self, block: BlockContainer) {
        let update = self.chain.set_head(&block);
        self.blocks_by_hash.add(block);
        self.revise(update);
    }

    /// Store in memory a block that may be the one on the chain, but its source
    /// isn't enough to replace what is known: it's from an upstream behind the
    /// others, or from a node that may be on another fork.
    pub fn memoize_if_continues(&self, block: BlockContainer) {
        let update = self.chain.extend(&block);
        self.blocks_by_hash.add(block);
        self.revise(update);
    }

    /// Store in memory a block that is not known to be on the chain: it's on a
    /// wrong fork, or may be already replaced.
    ///
    /// It's correct data for its hash, but maybe not _the_ block at that
    /// height, so unlike with [`memoize_block`](Self::memoize_block) it's not
    /// available by height and doesn't evict the block that is.
    pub fn memoize_by_hash(&self, block: BlockContainer) {
        self.chain.add(&block);
        self.blocks_by_hash.add(block);
    }

    /// Stop treating the branch that ends with `tip` as a part of the chain, see
    /// [`ChainIndex::drop_branch`].
    pub fn drop_branch(&self, tip: &BlockContainer, common: u64) {
        let update = self.chain.drop_branch(tip, common);
        self.revise(update);
    }

    /// Whether the height is above all blocks known to be on the chain.
    pub fn is_above_known(&self, height: u64) -> bool {
        self.chain.is_above_known(height)
    }

    /// The block to memoize in order to link the `head` to the known chain. None
    /// if it's linked, or if it doesn't matter, because nothing is cached for
    /// the heights that may be replaced.
    pub fn missing_link(&self, head: &BlockContainer) -> Option<BlockRef> {
        let link = self.chain.missing_link(head)?;
        let heights = ChainIndex::in_question(head);
        let may_be_replaced = |tx: &TxContainer| {
            self.chain
                .actual_height(tx.block_hash, tx.height)
                .is_none_or(|height| heights.contains(&height))
        };
        let matters =
            self.txs_by_hash.any(may_be_replaced) || self.receipts_by_hash.any(may_be_replaced);
        matters.then_some(link)
    }

    /// Don't answer from the cache for what the `head` may have replaced until
    /// the returned value is dropped.
    pub fn suspend(&self, head: &BlockContainer) -> Suspension<'_> {
        self.chain.suspend(head)
    }

    /// Evict whatever is not on the chain anymore after the update.
    fn revise(&self, update: ChainUpdate) {
        let Some(heights) = update.revised else {
            return;
        };
        if let Some(replaced) = update.replaced {
            tracing::debug!(%replaced, "block replaced at its height (reorg), evicting it");
        }
        let lost = |tx: &TxContainer| self.chain.is_lost(tx.block_hash, tx.height, &heights);
        let txs = self.txs_by_hash.evict_matching(lost);
        let receipts = self.receipts_by_hash.evict_matching(lost);
        if let Some(redis) = &self.redis {
            // Redis can't be scanned, but may have more of them than the memory
            let of_dropped = update
                .dropped
                .iter()
                .filter_map(|id| self.blocks_by_hash.get(id))
                .flat_map(|block| block.transaction_hashes);
            let stale: Vec<TxId> = txs.into_iter().chain(receipts).chain(of_dropped).collect();
            redis.evict_txs(&stale);
            redis.evict_receipts(&stale);
        }
        // Note: we intentionally do NOT evict its height. Even for replaced
        // blocks, the old hash→height mapping remains valid (that hash really
        // was at that height once). This matches the legacy behavior where
        // HeightByHashRedisCache is not evicted on reorgs.
        if let Some(replaced) = update.replaced {
            self.blocks_by_hash.evict(&replaced);
            if let Some(redis) = &self.redis {
                redis.evict_block(&replaced);
            }
        }
    }

    /// Cache a transaction. Pending transactions (not in a block yet) are
    /// ignored — their content changes once they are mined.
    ///
    /// Ignored too if it's located in a block that isn't on the chain, which is
    /// what a node on another fork, or late with a reorg, may respond with.
    pub fn cache_tx(&self, tag: CacheTag, tx: TxContainer) {
        if self.chain.contradicts(tx.block_hash, tx.height) {
            return;
        }
        if let (CacheTag::Requested, Some(redis), Some(block_hash)) =
            (tag, &self.redis, &tx.block_hash)
        {
            // The Redis TTL is derived from the block's age, so the tx is
            // stored only when its block is known to the cache
            if let Some(block) = self.blocks_by_hash.get(block_hash) {
                redis.write_tx(tx.clone(), block.timestamp);
            }
        }
        self.txs_by_hash.add(tx);
    }

    /// Cache a transaction receipt.
    ///
    /// `current_height` is the caller's view of the chain head — `Caches`
    /// deliberately tracks no head itself. Redis keeps any receipt (with a
    /// confirmation-based TTL), while memory only takes receipts within the
    /// recency window, see [`ReceiptByHashCache::accepts`]. The location is
    /// checked the same way as for a [transaction](Self::cache_tx).
    pub fn cache_receipt(&self, tag: CacheTag, receipt: TxContainer, current_height: Option<u64>) {
        if self.chain.contradicts(receipt.block_hash, receipt.height) {
            return;
        }
        if let (CacheTag::Requested, Some(redis)) = (tag, &self.redis) {
            redis.write_receipt(receipt.clone(), current_height);
        }
        if !self
            .receipts_by_hash
            .accepts(receipt.height, current_height)
        {
            return;
        }
        self.receipts_by_hash.add(receipt);
    }

    /// Cache all transactions of a block.
    ///
    /// The same transaction may be in different blocks at the different sides of
    /// a reorg or a fork, but it has only one location on the chain. So if the
    /// block isn't known to be there, its transactions are available only
    /// together, as [the ones of that block](Self::get_block_txs).
    pub fn cache_block_txs(&self, tag: CacheTag, block: &BlockRef, txs: Vec<TxContainer>) {
        if self.chain.hash_at(block.height) == Some(block.hash) {
            for tx in txs {
                self.cache_tx(tag, tx);
            }
        } else {
            self.txs_by_block.add(block.hash, txs);
        }
    }

    // ─── Readers ──────────────────────────────────────────────────────────

    /// Look up a cached block by its hash.
    pub fn get_block_by_hash(&self, id: &BlockId) -> Option<BlockContainer> {
        self.blocks_by_hash.get(id)
    }

    /// Look up the block hash at a given height.
    pub fn get_hash_by_height(&self, height: u64) -> Option<BlockId> {
        self.chain.hash_at(height)
    }

    /// Look up the height for a given block hash.
    pub fn get_height_by_hash(&self, id: &BlockId) -> Option<u64> {
        self.chain.height_of(id)
    }

    /// Look up a cached transaction by its hash.
    pub fn get_tx_by_hash(&self, id: &TxId) -> Option<TxContainer> {
        self.txs_by_hash.get(id).filter(|tx| self.is_current(tx))
    }

    /// Look up all transactions of a block that isn't known to be on the chain.
    pub fn get_block_txs(&self, id: &BlockId) -> Option<Arc<[TxContainer]>> {
        self.txs_by_block.get(id)
    }

    /// Look up a cached receipt by its transaction hash.
    pub fn get_receipt_by_hash(&self, id: &TxId) -> Option<TxContainer> {
        self.receipts_by_hash
            .get(id)
            .filter(|receipt| self.is_current(receipt))
    }

    /// Whether a transaction, or a receipt, is still where it was when cached.
    fn is_current(&self, tx: &TxContainer) -> bool {
        !self.chain.contradicts(tx.block_hash, tx.height)
            && !self.chain.is_unsettled(tx.block_hash, tx.height)
    }

    /// Redis may have what was stored before the chain has changed, by this or
    /// another instance, because it can't be evicted from there without knowing
    /// the transactions. The memory has only what came after.
    fn is_current_in_redis(&self, tx: &TxContainer) -> bool {
        self.is_current(tx) && !self.chain.is_revised(tx.block_hash, tx.height)
    }

    // ─── Read-through readers (memory first, then Redis) ──────────────────

    /// Look up a block by its hash, falling back to Redis on a memory miss.
    pub async fn read_block_by_hash(&self, id: &BlockId) -> Option<BlockContainer> {
        if let Some(block) = self.blocks_by_hash.get(id) {
            return Some(block);
        }
        self.redis.as_ref()?.read_block(id).await
    }

    /// Look up a transaction by its hash, falling back to Redis on a memory
    /// miss.
    pub async fn read_tx_by_hash(&self, id: &TxId) -> Option<TxContainer> {
        if let Some(tx) = self.get_tx_by_hash(id) {
            return Some(tx);
        }
        let tx = self.redis.as_ref()?.read_tx(id).await?;
        self.is_current_in_redis(&tx).then_some(tx)
    }

    /// Look up a receipt by its transaction hash, falling back to Redis on a
    /// memory miss.
    pub async fn read_receipt_by_hash(&self, id: &TxId) -> Option<TxContainer> {
        if let Some(receipt) = self.get_receipt_by_hash(id) {
            return Some(receipt);
        }
        let receipt = self.redis.as_ref()?.read_receipt(id).await?;
        self.is_current_in_redis(&receipt).then_some(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::chain_index::REORG_DEPTH;
    use crate::data::TxId;
    use jiff::Timestamp;
    use std::sync::Arc;

    fn make_block(hash_byte: u8, height: u64) -> BlockContainer {
        let mut hash = [0u8; 32];
        hash[0] = hash_byte;
        let mut parent = [0u8; 32];
        parent[0] = hash_byte.wrapping_sub(1);
        BlockContainer {
            hash: BlockId::from_bytes(hash),
            height,
            parent_hash: Some(BlockId::from_bytes(parent)),
            total_difficulty: alloy::primitives::U256::ZERO,
            timestamp: Timestamp::UNIX_EPOCH,
            transaction_hashes: Vec::<TxId>::new(),
            json: Some(Arc::from(b"{}".as_slice())),
            header_json: None,
        }
    }

    #[test]
    fn cache_latest_block() {
        let caches = Caches::new();
        let block = make_block(1, 100);

        caches.cache(CacheTag::Latest, block.clone());

        assert_eq!(caches.get_block_by_hash(&block.hash).unwrap().height, 100);
        assert_eq!(caches.get_hash_by_height(100), Some(block.hash));
        assert_eq!(caches.get_height_by_hash(&block.hash), Some(100));
    }

    #[test]
    fn cache_requested_block() {
        let caches = Caches::new();
        let block = make_block(1, 100);

        caches.cache(CacheTag::Requested, block.clone());

        assert!(caches.get_block_by_hash(&block.hash).is_some());
    }

    #[test]
    fn reorg_evicts_old_block() {
        let caches = Caches::new();
        let original = make_block(1, 100);
        let replacement = make_block(2, 100);

        caches.cache(CacheTag::Latest, original.clone());
        caches.cache(CacheTag::Latest, replacement.clone());

        // Old block is gone
        assert!(caches.get_block_by_hash(&original.hash).is_none());
        // New block is present
        assert!(caches.get_block_by_hash(&replacement.hash).is_some());
        // Height points to new hash
        assert_eq!(caches.get_hash_by_height(100), Some(replacement.hash));
    }

    #[test]
    fn requested_block_does_not_replace_the_one_on_the_chain() {
        let caches = Caches::new();
        let actual = make_block(1, 100);
        let replaced = make_block(2, 100);

        caches.cache(CacheTag::Latest, actual.clone());
        caches.cache(CacheTag::Requested, replaced.clone());

        assert_eq!(caches.get_hash_by_height(100), Some(actual.hash));
        assert!(caches.get_block_by_hash(&actual.hash).is_some());
        assert!(caches.get_block_by_hash(&replaced.hash).is_some());
        assert_eq!(caches.get_height_by_hash(&replaced.hash), Some(100));
    }

    #[test]
    fn requested_block_is_not_available_by_height_when_the_chain_is_unknown() {
        let caches = Caches::new();

        caches.cache(CacheTag::Requested, make_block(1, 100));

        assert_eq!(caches.get_hash_by_height(100), None);
    }

    /// Blocks on top of each other, starting from the height 100.
    fn make_chain(first_hash_byte: u8, len: u8) -> Vec<BlockContainer> {
        (0..len)
            .map(|i| make_block(first_hash_byte + i, 100 + u64::from(i)))
            .collect()
    }

    fn with_chain(chain: &[BlockContainer]) -> Caches {
        let caches = Caches::new();
        for block in chain {
            caches.cache(CacheTag::Latest, block.clone());
        }
        caches
    }

    #[test]
    fn next_block_keeps_the_chain() {
        let chain = make_chain(10, 4);
        let caches = with_chain(&chain[..3]);
        let tx = make_tx(0xa1, &chain[1]);
        caches.cache_tx(CacheTag::Latest, tx.clone());

        new_head(&caches, &chain[3]);

        for block in &chain[..3] {
            assert_eq!(caches.get_hash_by_height(block.height), Some(block.hash));
        }
        assert!(caches.get_tx_by_hash(&tx.hash).is_some());
    }

    #[test]
    fn new_branch_drops_blocks_down_to_the_common_one() {
        let chain = make_chain(10, 3);
        let caches = with_chain(&chain);
        let common_tx = make_tx(0xa1, &chain[0]);
        let stale_tx = make_tx(0xa2, &chain[1]);
        caches.cache_tx(CacheTag::Latest, common_tx.clone());
        caches.cache_tx(CacheTag::Latest, stale_tx.clone());
        // It's not known to be on the chain yet, but links the new tip to the common block
        let mut new_parent = make_block(50, 101);
        new_parent.parent_hash = Some(chain[0].hash);
        caches.cache(CacheTag::Requested, new_parent.clone());

        new_head(&caches, &make_block(51, 102));

        assert_eq!(caches.get_hash_by_height(100), Some(chain[0].hash));
        assert_eq!(caches.get_hash_by_height(101), Some(new_parent.hash));
        assert!(caches.get_tx_by_hash(&common_tx.hash).is_some());
        assert!(caches.get_tx_by_hash(&stale_tx.hash).is_none());
        assert!(caches.get_block_by_hash(&chain[1].hash).is_some());
    }

    #[test]
    fn blocks_below_a_gap_are_not_trusted() {
        let chain = make_chain(10, 2);
        let caches = with_chain(&chain);
        // Its block was never seen as a head
        let tx = make_tx(0xa1, &make_block(60, 102));
        caches.cache_tx(CacheTag::Latest, tx.clone());

        new_head(&caches, &make_block(50, 104));

        assert_eq!(caches.get_hash_by_height(100), None);
        assert_eq!(caches.get_hash_by_height(101), None);
        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn blocks_deeper_than_a_reorg_are_kept_after_a_gap() {
        let chain = make_chain(10, 1);
        let caches = with_chain(&chain);

        new_head(&caches, &make_block(50, 100 + REORG_DEPTH + 1));

        assert_eq!(caches.get_hash_by_height(100), Some(chain[0].hash));
    }

    #[test]
    fn shorter_chain_drops_blocks_above() {
        let chain = make_chain(10, 4);
        let caches = with_chain(&chain);
        let mut replacement = make_block(50, 101);
        replacement.parent_hash = Some(chain[0].hash);

        new_head(&caches, &replacement);

        assert_eq!(caches.get_hash_by_height(100), Some(chain[0].hash));
        assert_eq!(caches.get_hash_by_height(102), None);
        assert_eq!(caches.get_hash_by_height(103), None);
    }

    #[test]
    fn shorter_chain_drops_blocks_above_when_its_height_was_skipped() {
        let chain = make_chain(10, 4);
        let caches = with_chain(&[chain[0].clone(), chain[2].clone(), chain[3].clone()]);
        let mut head = make_block(50, 101);
        head.parent_hash = Some(chain[0].hash);

        new_head(&caches, &head);

        assert_eq!(caches.get_hash_by_height(100), Some(chain[0].hash));
        assert_eq!(caches.get_hash_by_height(102), None);
        assert_eq!(caches.get_hash_by_height(103), None);
    }

    #[test]
    fn block_of_a_lagging_upstream_keeps_blocks_above() {
        let chain = make_chain(10, 4);
        let caches = with_chain(&[chain[0].clone(), chain[2].clone(), chain[3].clone()]);

        new_head(&caches, &chain[1]);

        assert_eq!(caches.get_hash_by_height(103), Some(chain[3].hash));
    }

    #[test]
    fn skipped_block_is_on_the_chain_when_the_next_one_is_built_on_it() {
        let chain = make_chain(10, 4);
        let caches = with_chain(&[chain[0].clone(), chain[2].clone()]);

        caches.cache(CacheTag::Requested, chain[1].clone());

        assert_eq!(caches.get_hash_by_height(101), Some(chain[1].hash));
    }

    #[test]
    fn block_that_only_may_be_on_the_chain_replaces_nothing() {
        let chain = make_chain(10, 4);
        let caches = with_chain(&chain);
        let tx = make_tx(0xa1, &chain[2]);
        caches.cache_tx(CacheTag::Latest, tx.clone());

        caches.memoize_if_continues(make_block(50, 101));
        caches.memoize_if_continues(make_block(60, 104));

        for block in &chain {
            assert_eq!(caches.get_hash_by_height(block.height), Some(block.hash));
        }
        assert_eq!(caches.get_hash_by_height(104), None);
        assert!(caches.get_tx_by_hash(&tx.hash).is_some());
    }

    #[test]
    fn shorter_chain_drops_all_blocks_above() {
        let chain = make_chain(10, 21);
        let caches = with_chain(&chain);
        let last = &chain[20];
        let tx = make_tx(0xa1, last);
        caches.cache_tx(CacheTag::Latest, tx.clone());

        new_head(&caches, &make_block(50, 100));

        for block in &chain[1..] {
            assert_eq!(caches.get_hash_by_height(block.height), None);
        }
        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn shorter_chain_drops_blocks_above_the_skipped_ones() {
        let chain = make_chain(10, 5);
        let caches = with_chain(&chain[..2]);
        // The blocks between the last one and the others are never seen
        caches.chain.set_head(&chain[4]);
        caches.chain.set_head(&chain[1]);

        new_head(&caches, &make_block(50, 102));

        assert_eq!(caches.get_hash_by_height(104), None);
    }

    #[test]
    fn unrelated_block_far_above_does_not_continue_the_chain() {
        let caches = with_chain(&make_chain(10, 1));

        caches.memoize_if_continues(make_block(50, 100 + REORG_DEPTH + 1));

        assert_eq!(caches.get_hash_by_height(100 + REORG_DEPTH + 1), None);
    }

    #[test]
    fn late_response_with_a_dropped_block_is_not_cached() {
        let chain = make_chain(10, 3);
        let caches = with_chain(&chain);
        caches.drop_branch(&chain[2], 100);
        let tx = make_tx(0xa1, &chain[1]);

        caches.cache_tx(CacheTag::Requested, tx.clone());

        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn dropped_block_is_trusted_again_once_it_is_back_on_the_chain() {
        let chain = make_chain(10, 3);
        let caches = with_chain(&chain);
        caches.drop_branch(&chain[2], 100);
        for block in &chain[1..] {
            caches.cache(CacheTag::Latest, block.clone());
        }
        let tx = make_tx(0xa1, &chain[1]);

        caches.cache_tx(CacheTag::Requested, tx.clone());

        assert!(caches.get_tx_by_hash(&tx.hash).is_some());
    }

    #[test]
    fn reorg_evicts_transactions_of_a_block_known_by_header() {
        let caches = Caches::new();
        let mut original = make_block(1, 100);
        original.json = None;
        let tx = make_tx(0xa1, &original);
        caches.cache(CacheTag::Latest, original);
        caches.cache_tx(CacheTag::Requested, tx.clone());

        caches.cache(CacheTag::Latest, make_block(2, 100));

        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    fn new_head(caches: &Caches, head: &BlockContainer) {
        caches.cache(CacheTag::Latest, head.clone());
    }

    #[test]
    fn new_branch_evicts_transactions_with_unknown_height() {
        let chain = make_chain(10, 3);
        let caches = with_chain(&chain);
        // Bitcoin gives only the block hash of a transaction
        let mut tx = make_tx(0xa1, &chain[1]);
        tx.height = None;
        caches.cache_tx(CacheTag::Latest, tx.clone());

        new_head(&caches, &make_block(50, 103));

        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn header_does_not_replace_the_block_with_its_json() {
        let caches = Caches::new();
        let mut block = make_block(1, 100);
        block.transaction_hashes = vec![TxId::from_bytes([5; 32])];
        let mut header = block.clone();
        header.transaction_hashes = Vec::new();
        header.json = None;

        caches.cache(CacheTag::Requested, block.clone());
        caches.cache(CacheTag::Latest, header);

        let cached = caches.get_block_by_hash(&block.hash).unwrap();
        assert!(cached.json.is_some());
        assert_eq!(cached.transaction_hashes, block.transaction_hashes);
    }

    #[test]
    fn dropped_branch_is_not_available_by_height() {
        let blocks = make_chain(10, 4);
        let caches = with_chain(&blocks);

        caches.drop_branch(&blocks[3], 100);

        assert_eq!(caches.get_hash_by_height(100), Some(blocks[0].hash));
        assert_eq!(caches.get_hash_by_height(101), None);
        assert_eq!(caches.get_hash_by_height(102), None);
        assert_eq!(caches.get_hash_by_height(103), None);
    }

    #[test]
    fn dropped_branch_evicts_its_transactions() {
        let caches = Caches::new();
        let mut block = make_block(1, 100);
        let tx = make_tx(5, &block);
        block.transaction_hashes = vec![tx.hash];
        caches.cache(CacheTag::Latest, block.clone());
        caches.cache_tx(CacheTag::Latest, tx.clone());

        caches.drop_branch(&block, 99);

        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn dropping_branch_stops_at_block_that_is_its_own_parent() {
        let caches = Caches::new();
        let mut block = make_block(1, 100);
        block.parent_hash = Some(block.hash);
        caches.cache(CacheTag::Latest, block.clone());

        caches.drop_branch(&block, 0);

        assert_eq!(caches.get_hash_by_height(100), None);
    }

    #[test]
    fn reorg_preserves_old_hash_to_height() {
        let caches = Caches::new();
        let original = make_block(1, 100);
        let replacement = make_block(2, 100);

        caches.cache(CacheTag::Latest, original.clone());
        caches.cache(CacheTag::Latest, replacement.clone());

        // The old hash→height mapping is intentionally kept
        assert_eq!(caches.get_height_by_hash(&original.hash), Some(100));
        assert_eq!(caches.get_height_by_hash(&replacement.hash), Some(100));
    }

    fn make_tx(hash_byte: u8, block: &BlockContainer) -> TxContainer {
        let mut hash = [0u8; 32];
        hash[0] = hash_byte;
        TxContainer {
            hash: TxId::from_bytes(hash),
            block_hash: Some(block.hash),
            height: Some(block.height),
            json: Some(Arc::from(b"{}".as_slice())),
        }
    }

    #[test]
    fn caches_and_reads_tx() {
        let caches = Caches::new();
        let block = make_block(1, 100);
        let tx = make_tx(0xa1, &block);

        caches.cache_tx(CacheTag::Requested, tx.clone());

        assert_eq!(caches.get_tx_by_hash(&tx.hash), Some(tx));
    }

    #[test]
    fn pending_tx_not_cached() {
        let caches = Caches::new();
        let block = make_block(1, 100);
        let mut tx = make_tx(0xa1, &block);
        tx.block_hash = None;

        caches.cache_tx(CacheTag::Requested, tx.clone());

        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn caches_recent_receipt() {
        let caches = Caches::new();
        let block = make_block(1, 100);
        let receipt = make_tx(0xa1, &block);

        caches.cache_receipt(CacheTag::Requested, receipt.clone(), Some(102));

        assert!(caches.get_receipt_by_hash(&receipt.hash).is_some());
    }

    #[test]
    fn old_receipt_not_cached() {
        let caches = Caches::new();
        let block = make_block(1, 100);
        let receipt = make_tx(0xa1, &block);

        caches.cache_receipt(CacheTag::Requested, receipt.clone(), Some(200));

        assert!(caches.get_receipt_by_hash(&receipt.hash).is_none());
    }

    #[test]
    fn receipt_not_cached_without_known_head() {
        let caches = Caches::new();
        let block = make_block(1, 100);
        let receipt = make_tx(0xa1, &block);

        caches.cache_receipt(CacheTag::Requested, receipt.clone(), None);

        assert!(caches.get_receipt_by_hash(&receipt.hash).is_none());
    }

    #[test]
    fn reorg_evicts_old_block_receipts() {
        let caches = Caches::new();
        let mut original = make_block(1, 100);
        let receipt = make_tx(0xa1, &original);
        original.transaction_hashes = vec![receipt.hash];

        caches.cache(CacheTag::Latest, original);
        caches.cache_receipt(CacheTag::Requested, receipt.clone(), Some(100));

        // Reorg: a different block takes height 100
        caches.cache(CacheTag::Latest, make_block(2, 100));

        assert!(caches.get_receipt_by_hash(&receipt.hash).is_none());
    }

    #[test]
    fn reorg_evicts_old_block_transactions() {
        let caches = Caches::new();
        let mut original = make_block(1, 100);
        let tx = make_tx(0xa1, &original);
        original.transaction_hashes = vec![tx.hash];

        caches.cache(CacheTag::Latest, original);
        caches.cache_tx(CacheTag::Requested, tx.clone());

        // Reorg: a different block takes height 100
        caches.cache(CacheTag::Latest, make_block(2, 100));

        assert!(caches.get_tx_by_hash(&tx.hash).is_none());
    }

    #[test]
    fn missing_block_returns_none() {
        let caches = Caches::new();
        let id = BlockId::from_bytes([0xff; 32]);
        assert!(caches.get_block_by_hash(&id).is_none());
        assert!(caches.get_hash_by_height(999).is_none());
        assert!(caches.get_height_by_hash(&id).is_none());
    }

    #[test]
    fn sequential_blocks_all_cached() {
        let caches = Caches::new();
        for i in 0..10u8 {
            let block = make_block(i, i as u64);
            caches.cache(CacheTag::Latest, block);
        }
        for i in 0..10u8 {
            let mut hash = [0u8; 32];
            hash[0] = i;
            let id = BlockId::from_bytes(hash);
            assert!(caches.get_block_by_hash(&id).is_some());
            assert_eq!(caches.get_hash_by_height(i as u64), Some(id));
        }
    }
}
