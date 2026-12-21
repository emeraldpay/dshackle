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

//! In-memory LRU cache mapping block hashes to their heights.
//!
//! This is the reverse of [`super::height_cache::HeightCache`] — useful for
//! quick height lookups when only the block hash is known. Together with the
//! height it keeps the parent, so it's possible to go through a chain after the
//! blocks themselves, which are much larger, are gone from the cache.

use super::recent_entries;
use crate::data::{BlockContainer, BlockId};
use moka::sync::Cache;

/// Default capacity. More than there are heights in
/// [`super::height_cache::HeightCache`], because it's also for the blocks which
/// aren't on the chain.
const DEFAULT_MAX_ENTRIES: u64 = 1024;

/// The place of a block.
#[derive(Clone, Copy)]
struct Position {
    height: u64,
    parent: Option<BlockId>,
    replaced: bool,
}

/// LRU cache of `block hash → height` mappings.
pub struct HeightByHashCache {
    inner: Cache<BlockId, Position>,
}

impl HeightByHashCache {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_MAX_ENTRIES)
    }

    pub fn with_capacity(max_entries: u64) -> Self {
        Self {
            inner: recent_entries(max_entries),
        }
    }

    /// Look up the height for a given block hash.
    pub fn get(&self, id: &BlockId) -> Option<u64> {
        self.inner.get(id).map(|position| position.height)
    }

    /// The parent of the given block, unless the block came without it.
    pub fn parent(&self, id: &BlockId) -> Option<BlockId> {
        self.inner.get(id)?.parent
    }

    /// Record the place of a block.
    pub fn add(&self, block: &BlockContainer) {
        let known = self.inner.get(&block.hash);
        self.inner.insert(
            block.hash,
            Position {
                height: block.height,
                // The same block may come first in full, and then as a bare head
                parent: block
                    .parent_hash
                    .or_else(|| known.and_then(|known| known.parent)),
                replaced: known.is_some_and(|known| known.replaced),
            },
        );
    }

    /// Whether the block is known to be not on the chain. It's different from
    /// just not knowing if it's there.
    pub fn is_replaced(&self, id: &BlockId) -> bool {
        self.inner.get(id).is_some_and(|position| position.replaced)
    }

    pub fn set_replaced(&self, id: &BlockId, replaced: bool) {
        if let Some(position) = self.inner.get(id)
            && position.replaced != replaced
        {
            self.inner.insert(
                *id,
                Position {
                    replaced,
                    ..position
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    fn make_block(hash_byte: u8, height: u64) -> BlockContainer {
        let mut hash = [0u8; 32];
        hash[0] = hash_byte;
        BlockContainer {
            hash: BlockId::from_bytes(hash),
            height,
            parent_hash: None,
            total_difficulty: alloy::primitives::U256::ZERO,
            timestamp: Timestamp::UNIX_EPOCH,
            transaction_hashes: vec![],
            json: None,
            header_json: None,
        }
    }

    #[test]
    fn stores_and_retrieves() {
        let cache = HeightByHashCache::new();
        let block = make_block(1, 100);
        cache.add(&block);
        assert_eq!(cache.get(&block.hash), Some(100));
    }

    #[test]
    fn returns_none_for_missing() {
        let cache = HeightByHashCache::new();
        let id = BlockId::from_bytes([0xff; 32]);
        assert!(cache.get(&id).is_none());
    }

    #[test]
    fn bare_block_keeps_the_known_parent() {
        let cache = HeightByHashCache::new();
        let bare = make_block(1, 100);
        let mut full = bare.clone();
        full.parent_hash = Some(BlockId::from_bytes([7; 32]));

        cache.add(&full);
        cache.add(&bare);

        assert_eq!(cache.parent(&bare.hash), full.parent_hash);
    }
}
