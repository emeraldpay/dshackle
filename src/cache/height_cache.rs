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

//! In-memory LRU cache mapping block heights to block hashes.
//!
//! When a new block replaces an existing entry at the same height (i.e., a
//! chain reorganization), the previous hash is returned so callers can evict
//! the stale block from other caches.

use super::recent_entries;
use crate::data::BlockId;
use moka::sync::Cache;

/// Default capacity — keeps mappings for up to 512 recent heights.
const DEFAULT_MAX_HEIGHTS: u64 = 512;

#[derive(Clone, Copy)]
enum Slot {
    Block(BlockId),
    /// Whatever was there may be replaced, and it's unknown with what.
    Revised,
}

impl Slot {
    fn block(self) -> Option<BlockId> {
        match self {
            Slot::Block(hash) => Some(hash),
            Slot::Revised => None,
        }
    }
}

/// LRU cache of `height → block hash` mappings.
///
/// Detects chain reorganizations: when a block is inserted at a height that
/// already had a different hash, the old hash is returned.
pub struct HeightCache {
    inner: Cache<u64, Slot>,
}

impl HeightCache {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_MAX_HEIGHTS)
    }

    pub fn with_capacity(max_entries: u64) -> Self {
        Self {
            inner: recent_entries(max_entries),
        }
    }

    /// Look up the block hash at the given height.
    pub fn get(&self, height: u64) -> Option<BlockId> {
        self.inner.get(&height)?.block()
    }

    /// The heights with a known block, in no particular order.
    fn known(&self) -> impl Iterator<Item = u64> + '_ {
        self.inner
            .iter()
            .filter(|(_, slot)| slot.block().is_some())
            .map(|(height, _)| *height)
    }

    /// The highest known height.
    pub fn highest(&self) -> Option<u64> {
        self.known().max()
    }

    /// All known heights above the given one.
    pub fn known_above(&self, height: u64) -> Vec<u64> {
        self.known().filter(|known| *known > height).collect()
    }

    /// Record which block is at the height.
    ///
    /// Returns the **previous** hash at that height if it was different from the
    /// new one — this signals a reorg and lets the caller evict the replaced
    /// block.
    pub fn set(&self, height: u64, hash: BlockId) -> Option<BlockId> {
        let previous = self.get(height);
        self.inner.insert(height, Slot::Block(hash));
        previous.filter(|previous| *previous != hash)
    }

    /// Forget the block at the height, whichever it is, and return it. The
    /// height is [revised](Self::is_revised) then.
    pub fn revise(&self, height: u64) -> Option<BlockId> {
        let previous = self.get(height);
        self.inner.insert(height, Slot::Revised);
        previous
    }

    /// Whether the height lost its block, and there is no other known yet.
    pub fn is_revised(&self, height: u64) -> bool {
        matches!(self.inner.get(&height), Some(Slot::Revised))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(byte: u8) -> BlockId {
        BlockId::from_bytes([byte; 32])
    }

    #[test]
    fn stores_and_retrieves_height() {
        let cache = HeightCache::new();
        cache.set(100, hash(1));
        assert_eq!(cache.get(100), Some(hash(1)));
    }

    #[test]
    fn returns_none_for_missing_height() {
        let cache = HeightCache::new();
        assert!(cache.get(999).is_none());
    }

    #[test]
    fn returns_none_when_same_hash_reinserted() {
        let cache = HeightCache::new();
        assert!(cache.set(100, hash(1)).is_none());
        // Re-insert same block — no reorg
        assert!(cache.set(100, hash(1)).is_none());
    }

    #[test]
    fn detects_reorg() {
        let cache = HeightCache::new();

        cache.set(100, hash(1));
        let replaced = cache.set(100, hash(2));

        assert_eq!(replaced, Some(hash(1)));
        assert_eq!(cache.get(100), Some(hash(2)));
    }

    #[test]
    fn keeps_the_latest_heights() {
        let cache = HeightCache::with_capacity(16);

        for height in 0..1000 {
            cache.set(height, hash(1));
            cache.inner.run_pending_tasks();
            assert!(cache.get(height).is_some(), "height {height} is not kept");
        }
        assert_eq!(cache.highest(), Some(999));
    }
}
