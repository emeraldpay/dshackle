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

//! Composable cache-feeding layer for head blocks.
//!
//! [`CachingHead`] receives the new blocks of every upstream of a chain and
//! writes them to the [`Caches`]. One instance is created per blockchain — it
//! is the **single point** where head blocks enter the caching layer.
//!
//! It doesn't listen to the upstreams on its own, because a block may be cached
//! as the one at its height only after it's known which fork it belongs to. So
//! the [fork group](crate::upstream::fork::ForkGroup) passes a block here
//! together with the verdict.

use crate::cache::{CacheTag, Caches, Suspension};
use crate::data::BlockContainer;
use crate::upstream::continuous_head::fetcher::BlockFetcher;
use crate::upstream::continuous_head::source::BlockSource;
use crate::upstream::fork::ForkStatus;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::{Instant, timeout_at};

/// Limit for getting all the skipped blocks. The upstream isn't judged by its
/// new block until then, so it's better to lose a part of the cache.
const LINK_TIMEOUT: Duration = Duration::from_secs(2);

/// Per-chain component that bridges upstream head events into the cache.
pub struct CachingHead {
    caches: Arc<Caches>,
    source: Option<Arc<dyn BlockSource>>,
    /// The upstreams usually report the same block at about the same time, and
    /// one of them is enough to get the blocks before it.
    linking: Mutex<()>,
}

impl CachingHead {
    /// The blocks skipped by the heads are read from the `source`. Without it,
    /// what is cached below such a gap is dropped.
    pub fn new(caches: Arc<Caches>, source: Option<Arc<dyn BlockSource>>) -> Self {
        Self {
            caches,
            source,
            linking: Mutex::new(()),
        }
    }

    /// Get the blocks between the new `head` and the ones known before, so it's
    /// possible to tell a reorg from just a gap.
    ///
    /// Until the returned value is dropped, which should be after the block is
    /// accepted, the cache doesn't answer for the heights in question.
    pub async fn link(&self, head: &BlockContainer) -> Option<Suspension<'_>> {
        let source = self.source.as_deref()?;
        self.caches.missing_link(head)?;
        let suspension = self.caches.suspend(head);
        let deadline = Instant::now() + LINK_TIMEOUT;
        let walk = async {
            let _linking = self.linking.lock().await;
            let fetcher = BlockFetcher::new(source, deadline);
            while let Some(link) = self.caches.missing_link(head) {
                match fetcher.block(&link.hash, link.height).await {
                    // Otherwise it would be missing again
                    Some(block) if block.height == link.height && block.parent_hash.is_some() => {
                        self.caches.memoize_by_hash(block);
                    }
                    _ => break,
                }
            }
        };
        if timeout_at(deadline, walk).await.is_err() {
            tracing::debug!(
                height = head.height,
                "Too slow to get the blocks before the new head"
            );
        }
        Some(suspension)
    }

    /// Cache a new block of the upstream that decides on what the chain is.
    pub fn follow(&self, block: &BlockContainer) {
        self.caches.cache(CacheTag::Latest, block.clone());
    }

    /// Cache a new block of an upstream, which got the `verdict` with it.
    pub fn accept(&self, block: &BlockContainer, verdict: Option<ForkStatus>) {
        match verdict {
            Some(ForkStatus::New | ForkStatus::Outrun) => self.follow(block),
            // There are chains where the difficulty is the same for all blocks
            Some(ForkStatus::Equal) if self.caches.is_above_known(block.height) => {
                self.follow(block)
            }
            // By difficulty, it's also a block of another branch
            Some(ForkStatus::Equal | ForkStatus::Fallbehind) => {
                self.caches.memoize_if_continues(block.clone());
            }
            Some(ForkStatus::Rejected { common }) => {
                if let Some(common) = common {
                    self.caches.drop_branch(block, common);
                }
                self.caches.memoize_by_hash(block.clone());
            }
            None => self.caches.memoize_by_hash(block.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::{BlockId, TxContainer, TxId};
    use crate::upstream::continuous_head::testing::{Chain, StoredBlocks};

    fn make_block(hash_byte: u8, height: u64) -> crate::data::BlockContainer {
        let mut hash = [0u8; 32];
        hash[0] = hash_byte;
        crate::data::BlockContainer {
            hash: BlockId::from_bytes(hash),
            height,
            parent_hash: None,
            total_difficulty: alloy::primitives::U256::ZERO,
            timestamp: jiff::Timestamp::UNIX_EPOCH,
            transaction_hashes: vec![],
            json: None,
            header_json: None,
        }
    }

    #[test]
    fn caches_block_from_head() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let block = make_block(1, 100);

        caching.accept(&block, Some(ForkStatus::New));

        assert_eq!(caches.get_height_by_hash(&block.hash), Some(100));
        assert_eq!(caches.get_hash_by_height(100), Some(block.hash));
        assert!(caches.get_block_by_hash(&block.hash).is_some());
    }

    #[test]
    fn handles_reorg_via_different_hash_at_same_height() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let old = make_block(1, 100);
        let new = make_block(2, 100);

        caching.accept(&old, Some(ForkStatus::New));
        caching.accept(&new, Some(ForkStatus::New));

        assert_eq!(caches.get_hash_by_height(100), Some(new.hash));
        assert!(caches.get_block_by_hash(&old.hash).is_none());
    }

    #[test]
    fn reorg_of_several_blocks_drops_the_ones_replaced_unseen() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let old = make_block(1, 100);
        let new_tip = make_block(12, 101);

        caching.accept(&old, Some(ForkStatus::New));
        caching.accept(&new_tip, Some(ForkStatus::New));

        assert_eq!(caches.get_hash_by_height(100), None);
        assert_eq!(caches.get_hash_by_height(101), Some(new_tip.hash));
    }

    #[test]
    fn forked_block_does_not_replace_the_recognized_one() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let recognized = make_block(1, 100);
        let forked = make_block(2, 100);

        caching.accept(&recognized, Some(ForkStatus::New));
        caching.accept(&forked, Some(ForkStatus::Rejected { common: Some(99) }));

        assert_eq!(caches.get_hash_by_height(100), Some(recognized.hash));
        assert!(caches.get_block_by_hash(&recognized.hash).is_some());
        assert!(caches.get_block_by_hash(&forked.hash).is_some());
    }

    #[test]
    fn blocks_cached_before_the_fork_was_noticed_are_dropped() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let first = make_block(1, 100);
        let mut second = make_block(2, 101);
        second.parent_hash = Some(first.hash);

        caching.accept(&first, Some(ForkStatus::New));
        caching.accept(&second, Some(ForkStatus::Rejected { common: Some(99) }));

        assert_eq!(caches.get_hash_by_height(100), None);
        assert_eq!(caches.get_hash_by_height(101), None);
    }

    #[test]
    fn forked_block_is_cached_once_it_is_recognized() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let block = make_block(1, 100);

        caching.accept(&block, Some(ForkStatus::Rejected { common: Some(99) }));
        caching.accept(&block, Some(ForkStatus::New));

        assert_eq!(caches.get_hash_by_height(100), Some(block.hash));
    }

    /// A cache fed by a head that skips blocks, when they still can be found.
    struct Gaps {
        caches: Arc<Caches>,
        caching: CachingHead,
        source: Arc<StoredBlocks>,
    }

    impl Gaps {
        fn new(source: StoredBlocks) -> Self {
            let caches = Arc::new(Caches::new());
            let source = Arc::new(source);
            Self {
                caching: CachingHead::new(Arc::clone(&caches), Some(Arc::clone(&source) as _)),
                caches,
                source,
            }
        }

        async fn head(&self, block: &BlockContainer) {
            let _unsettled = self.caching.link(block).await;
            self.caching.accept(block, Some(ForkStatus::New));
        }

        /// Cache a transaction of the block.
        fn tx(&self, id: u8, block: &BlockContainer) -> TxId {
            let hash = TxId::from_bytes([id; 32]);
            self.caches.cache_tx(
                CacheTag::Requested,
                TxContainer {
                    hash,
                    block_hash: Some(block.hash),
                    height: Some(block.height),
                    json: None,
                },
            );
            hash
        }
    }

    #[tokio::test(start_paused = true)]
    async fn gap_without_a_reorg_keeps_the_cache() {
        let chain = Chain::new(1).grow(100, 5);
        let blocks = &chain.blocks;
        let gaps = Gaps::new(StoredBlocks::of(&chain));
        gaps.head(&blocks[0]).await;
        let seen = gaps.tx(1, &blocks[0]);
        let skipped = gaps.tx(2, &blocks[2]);

        gaps.head(&blocks[4]).await;

        assert!(gaps.caches.get_tx_by_hash(&seen).is_some());
        assert!(gaps.caches.get_tx_by_hash(&skipped).is_some());
        for block in blocks {
            assert_eq!(
                gaps.caches.get_hash_by_height(block.height),
                Some(block.hash)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn gap_with_a_reorg_drops_only_the_replaced_blocks() {
        let old = Chain::new(1).grow(100, 4);
        let new = old.fork_at(102, 2).grow(102, 4);
        let gaps = Gaps::new(StoredBlocks::with(&[&old, &new]));
        for block in &old.blocks {
            gaps.head(block).await;
        }
        let common = gaps.tx(1, &old.blocks[1]);
        let replaced = gaps.tx(2, &old.blocks[2]);

        gaps.head(&new.blocks[5]).await;

        assert!(gaps.caches.get_tx_by_hash(&common).is_some());
        assert!(gaps.caches.get_tx_by_hash(&replaced).is_none());
        for block in &new.blocks {
            assert_eq!(
                gaps.caches.get_hash_by_height(block.height),
                Some(block.hash)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn skipped_blocks_that_can_not_be_found_drop_the_cache_below() {
        let chain = Chain::new(1).grow(100, 5);
        let gaps = Gaps::new(StoredBlocks::of(&Chain::new(1)));
        gaps.head(&chain.blocks[0]).await;
        let tx = gaps.tx(1, &chain.blocks[0]);

        gaps.head(&chain.blocks[4]).await;

        assert!(gaps.caches.get_tx_by_hash(&tx).is_none());
        assert_eq!(gaps.caches.get_hash_by_height(100), None);
    }

    #[tokio::test(start_paused = true)]
    async fn skipped_blocks_are_not_requested_when_nothing_is_cached() {
        let chain = Chain::new(1).grow(100, 5);
        let gaps = Gaps::new(StoredBlocks::of(&chain));
        gaps.head(&chain.blocks[0]).await;

        gaps.head(&chain.blocks[4]).await;

        assert_eq!(gaps.source.fetches(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cache_does_not_answer_until_it_is_known_if_there_was_a_reorg() {
        let chain = Chain::new(1).grow(100, 3);
        let source = StoredBlocks::of(&chain).answering_after(Duration::from_millis(500));
        let gaps = Gaps::new(source);
        gaps.head(&chain.blocks[0]).await;
        let tx = gaps.tx(1, &chain.blocks[0]);

        let during = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            (
                gaps.caches.get_tx_by_hash(&tx),
                gaps.caches.get_hash_by_height(100),
            )
        };
        let (_, during) = tokio::join!(gaps.head(&chain.blocks[2]), during);

        assert_eq!(during, (None, None));
        assert!(gaps.caches.get_tx_by_hash(&tx).is_some());
        assert!(gaps.caches.get_hash_by_height(100).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn cache_does_not_answer_for_blocks_above_the_head_that_stepped_back() {
        let old = Chain::new(1).grow(100, 4);
        let new = old.fork_at(101, 2).grow(101, 2);
        let source = StoredBlocks::with(&[&old, &new]).answering_after(Duration::from_millis(500));
        let gaps = Gaps::new(source);
        for block in &old.blocks {
            gaps.caching.accept(block, Some(ForkStatus::New));
        }
        let last = &old.blocks[3];
        let tx = gaps.tx(1, last);
        gaps.tx(2, &old.blocks[1]);

        let during = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            (
                gaps.caches.get_tx_by_hash(&tx),
                gaps.caches.get_hash_by_height(last.height),
            )
        };
        let (_, during) = tokio::join!(gaps.head(&new.blocks[2]), during);

        assert_eq!(during, (None, None));
        assert!(gaps.caches.get_tx_by_hash(&tx).is_none());
        assert_eq!(gaps.caches.get_hash_by_height(last.height), None);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_source_does_not_hold_the_head_back() {
        let chain = Chain::new(1).grow(100, 3);
        let source = StoredBlocks::of(&chain).answering_after(Duration::from_secs(60));
        let gaps = Gaps::new(source);
        gaps.head(&chain.blocks[0]).await;
        gaps.tx(1, &chain.blocks[0]);

        let start = Instant::now();
        gaps.head(&chain.blocks[2]).await;

        assert!(start.elapsed() <= LINK_TIMEOUT + Duration::from_millis(10));
        assert_eq!(
            gaps.caches.get_hash_by_height(102),
            Some(chain.blocks[2].hash)
        );
    }

    #[test]
    fn block_with_no_known_fork_point_keeps_the_same_block_on_the_chain() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let block = make_block(1, 100);

        caching.accept(&block, Some(ForkStatus::New));
        caching.accept(&block, Some(ForkStatus::Rejected { common: None }));

        assert_eq!(caches.get_hash_by_height(100), Some(block.hash));
    }

    #[test]
    fn block_behind_continues_the_chain_but_does_not_replace_it() {
        let caches = Arc::new(Caches::new());
        let caching = CachingHead::new(Arc::clone(&caches), None);
        let chain = Chain::new(1).grow(100, 3);
        caching.accept(&chain.blocks[0], Some(ForkStatus::New));

        caching.accept(&chain.blocks[1], Some(ForkStatus::Equal));
        assert_eq!(caches.get_hash_by_height(101), Some(chain.blocks[1].hash));

        // Two blocks above the known ones, but of another chain
        let other = Chain::new(2).grow(102, 1);
        caching.accept(&other.blocks[0], Some(ForkStatus::Fallbehind));
        assert_eq!(caches.get_hash_by_height(102), None);
        assert_eq!(caches.get_hash_by_height(101), Some(chain.blocks[1].hash));
    }
}
