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

//! Which block is at which height of the chain.
//!
//! Having a block says nothing about its place: nodes return also the blocks
//! replaced by a reorg, and the upstreams may be on different forks. So
//! [`ChainIndex`] takes a block as the one at its height only when it comes from
//! a source that decides on that ([`set_head`](ChainIndex::set_head)), or when
//! it follows from the blocks already there.

use super::height_by_hash::HeightByHashCache;
use super::height_cache::HeightCache;
use crate::data::{BlockContainer, BlockId};
use std::ops::RangeInclusive;
use std::sync::{Mutex, RwLock};

/// How far from a new block the known ones may be replaced with it. Normally a
/// reorg is a block or two; this covers well beyond that.
pub const REORG_DEPTH: u64 = 16;

/// What a new block changed in the chain.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ChainUpdate {
    /// The block that was at the height of the new one.
    pub replaced: Option<BlockId>,
    /// All blocks that lost their place, including the replaced one.
    pub dropped: Vec<BlockId>,
    /// The heights where anything known before has to be checked against the
    /// index again; none if the block just continues the chain.
    pub revised: Option<RangeInclusive<u64>>,
}

/// A block known only by its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRef {
    pub hash: BlockId,
    pub height: u64,
}

pub struct ChainIndex {
    by_height: HeightCache,
    /// Of all seen blocks, not only of those on the chain.
    positions: HeightByHashCache,
    /// The heights being verified now, see [`suspend`](Self::suspend).
    suspended: RwLock<Vec<RangeInclusive<u64>>>,
    /// An update reads and changes several heights, and the updates come from
    /// different upstreams at the same time.
    update: Mutex<()>,
}

impl ChainIndex {
    pub fn new() -> Self {
        Self {
            by_height: HeightCache::new(),
            positions: HeightByHashCache::new(),
            suspended: RwLock::new(Vec::new()),
            update: Mutex::new(()),
        }
    }

    pub fn hash_at(&self, height: u64) -> Option<BlockId> {
        self.by_height
            .get(height)
            .filter(|_| !self.is_suspended(height))
    }

    pub fn height_of(&self, hash: &BlockId) -> Option<u64> {
        self.positions.get(hash)
    }

    /// Whether the location of some data, `block` at `height`, is not the one on
    /// the chain. A location the index knows nothing about is not contradicted.
    pub fn contradicts(&self, block: Option<BlockId>, height: Option<u64>) -> bool {
        let actual = self
            .actual_height(block, height)
            .and_then(|height| self.by_height.get(height));
        match actual {
            Some(actual) => Some(actual) != block,
            None => block.is_some_and(|id| self.positions.is_replaced(&id)),
        }
    }

    /// Whether what was stored for the location before now can't be trusted,
    /// because the chain has changed there, and it's not known how.
    pub fn is_revised(&self, block: Option<BlockId>, height: Option<u64>) -> bool {
        self.actual_height(block, height)
            .is_some_and(|height| self.by_height.is_revised(height))
    }

    /// Whether the location is one of those being verified now.
    pub fn is_unsettled(&self, block: Option<BlockId>, height: Option<u64>) -> bool {
        match self.actual_height(block, height) {
            Some(height) => self.is_suspended(height),
            None => !self.suspended.read().unwrap().is_empty(),
        }
    }

    /// Whether the data located in `block` at `height` has to be dropped once
    /// the `revised` heights have changed.
    ///
    /// A block never seen may have been at any height, including these.
    pub fn is_lost(
        &self,
        block: Option<BlockId>,
        height: Option<u64>,
        revised: &RangeInclusive<u64>,
    ) -> bool {
        match self.actual_height(block, height) {
            Some(height) => revised.contains(&height) && self.by_height.get(height) != block,
            None => true,
        }
    }

    /// The height of some data located in `block` at `height`: Bitcoin
    /// transactions come with only the hash of their block.
    pub fn actual_height(&self, block: Option<BlockId>, height: Option<u64>) -> Option<u64> {
        height.or_else(|| self.height_of(&block?))
    }

    /// Remember a block without deciding if it's on the chain. Though it
    /// certainly is there if the block above is.
    pub fn add(&self, block: &BlockContainer) {
        let _update = self.update.lock().unwrap();
        self.locate(block);
    }

    fn locate(&self, block: &BlockContainer) {
        self.positions.add(block);
        if self.by_height.get(block.height).is_none()
            && self.parent_of_next(block.height) == Some(block.hash)
        {
            self.place(block.height, block.hash);
        }
    }

    /// Put a block on the chain, and return the one it replaced there.
    fn place(&self, height: u64, hash: BlockId) -> Option<BlockId> {
        let replaced = self.by_height.set(height, hash);
        self.positions.set_replaced(&hash, false);
        if let Some(replaced) = replaced {
            self.positions.set_replaced(&replaced, true);
        }
        replaced
    }

    /// The `head` is on the chain, and so are its ancestors; whatever else is
    /// known there is replaced.
    pub fn set_head(&self, head: &BlockContainer) -> ChainUpdate {
        let _update = self.update.lock().unwrap();
        self.locate(head);
        self.settle(head)
    }

    /// Put the block on the chain if it continues what is known. If it doesn't,
    /// it's not enough to replace anything.
    pub fn extend(&self, block: &BlockContainer) -> ChainUpdate {
        let _update = self.update.lock().unwrap();
        self.locate(block);
        if self.continues(block) {
            self.settle(block)
        } else {
            ChainUpdate::default()
        }
    }

    /// Whether the height is above all blocks known to be on the chain.
    pub fn is_above_known(&self, height: u64) -> bool {
        self.by_height
            .highest()
            .is_none_or(|highest| highest < height)
    }

    fn continues(&self, block: &BlockContainer) -> bool {
        if !self.is_above_known(block.height) {
            return false;
        }
        let mut parent = self.positions.parent(&block.hash);
        for height in heights_below(block.height) {
            let known = self.by_height.get(height);
            if known.is_some() {
                return known == parent;
            }
            parent = self
                .known_at(parent, height)
                .and_then(|id| self.positions.parent(&id));
        }
        // The known blocks, if any, are too far to tell how they are related
        self.by_height.highest().is_none()
    }

    /// A reorg may replace several blocks, but not each of the new ones is
    /// always seen: a polled upstream skips the blocks between its polls, and a
    /// WebSocket one the blocks it had while disconnected. So the blocks below
    /// have to be linked to the head, or they are forgotten.
    fn settle(&self, head: &BlockContainer) -> ChainUpdate {
        if self.by_height.get(head.height) == Some(head.hash) {
            return ChainUpdate::default();
        }
        let replaced = self.place(head.height, head.hash);
        let mut dropped: Vec<BlockId> = replaced.into_iter().collect();
        let mut is_other_chain = replaced.is_some();

        let mut lowest = head.height;
        let mut parent = self.positions.parent(&head.hash);
        for height in heights_below(head.height) {
            let known = self.by_height.get(height);
            if known.is_some() && known == parent {
                break;
            }
            lowest = height;
            let ancestor = self.known_at(parent, height);
            let previous = match ancestor {
                Some(id) => self.place(height, id),
                None => self.by_height.revise(height),
            };
            if let Some(previous) = previous {
                dropped.push(previous);
                // Without the parent it's only not known if it's still there
                if parent.is_some() {
                    self.positions.set_replaced(&previous, true);
                    is_other_chain = true;
                }
            }
            parent = ancestor.and_then(|id| self.positions.parent(&id));
        }

        // The new chain may be shorter, at least for now. But a block above is
        // not a sign of it on its own, because upstreams go at a different pace.
        // So it has to be known that the blocks there are of another chain.
        let is_shorter = match self.parent_of_next(head.height) {
            Some(parent) => parent != head.hash,
            None => is_other_chain,
        };
        let above = if is_shorter {
            self.by_height.known_above(head.height)
        } else {
            Vec::new()
        };
        let mut highest = head.height;
        if let Some(top) = above.iter().max() {
            for height in &above {
                if let Some(id) = self.by_height.revise(*height) {
                    self.positions.set_replaced(&id, true);
                    dropped.push(id);
                }
            }
            // Including the ones that were skipped
            for height in heights_above(head.height).take_while(|height| height < top) {
                self.by_height.revise(height);
            }
            highest = u64::MAX;
        }

        let revised = lowest..=highest;
        let is_next = revised.start() == revised.end() && replaced.is_none();
        ChainUpdate {
            replaced,
            dropped,
            revised: (!is_next).then_some(revised),
        }
    }

    /// Stop treating the branch that ends with `tip` as a part of the chain,
    /// down to the `common` height, from which it's shared with the recognized
    /// chain.
    ///
    /// An upstream that is first to announce its blocks isn't known to be on a
    /// wrong fork until the others catch up, so by then the blocks are cached
    /// as the right ones. Nothing else replaces them if the recognized chain
    /// went through these heights unnoticed, e.g. between two polls.
    pub fn drop_branch(&self, tip: &BlockContainer, common: u64) -> ChainUpdate {
        let _update = self.update.lock().unwrap();
        self.positions.add(tip);
        let mut dropped = Vec::new();
        let mut lowest = tip.height;
        let mut next = Some(BlockRef {
            hash: tip.hash,
            height: tip.height,
        });
        while let Some(block) = next.filter(|block| block.height > common) {
            self.positions.set_replaced(&block.hash, true);
            if self.by_height.get(block.height) == Some(block.hash) {
                self.by_height.revise(block.height);
                dropped.push(block.hash);
            }
            lowest = block.height;
            next = self
                .positions
                .parent(&block.hash)
                .and_then(|hash| {
                    let height = self.positions.get(&hash)?;
                    Some(BlockRef { hash, height })
                })
                // Heights come from the upstream; without the check a
                // malformed block could make it an endless loop.
                .filter(|parent| parent.height < block.height);
        }
        let revised = (!dropped.is_empty()).then_some(lowest..=tip.height);
        ChainUpdate {
            replaced: None,
            dropped,
            revised,
        }
    }

    /// The block to get to link the `head` to the known chain, or as deep as a
    /// reorg may be. It's the head itself if it came without its parent.
    pub fn missing_link(&self, head: &BlockContainer) -> Option<BlockRef> {
        if self.by_height.get(head.height) == Some(head.hash) {
            return None;
        }
        let mut block = BlockRef {
            hash: head.hash,
            height: head.height,
        };
        let mut parent = head
            .parent_hash
            .or_else(|| self.positions.parent(&head.hash));
        for height in heights_below(head.height) {
            let Some(hash) = parent else {
                return Some(block);
            };
            if self.by_height.get(height) == Some(hash) {
                return None;
            }
            block = BlockRef { hash, height };
            if self.positions.get(&hash) != Some(height) {
                return Some(block);
            }
            parent = self.positions.parent(&hash);
        }
        None
    }

    /// The heights where the blocks may be replaced because of the `head`,
    /// including everything above it, as it may be a step back.
    pub fn in_question(head: &BlockContainer) -> RangeInclusive<u64> {
        head.height.saturating_sub(REORG_DEPTH)..=u64::MAX
    }

    /// Don't answer for the heights [in question](Self::in_question) for as long
    /// as the returned value exists. It's for the time it takes to find out if
    /// the blocks there are replaced.
    pub fn suspend(&self, head: &BlockContainer) -> Suspension<'_> {
        let heights = Self::in_question(head);
        self.suspended.write().unwrap().push(heights.clone());
        Suspension {
            index: self,
            heights,
        }
    }

    fn is_suspended(&self, height: u64) -> bool {
        self.suspended
            .read()
            .unwrap()
            .iter()
            .any(|heights| heights.contains(&height))
    }

    fn known_at(&self, hash: Option<BlockId>, height: u64) -> Option<BlockId> {
        hash.filter(|id| self.positions.get(id) == Some(height))
    }

    fn parent_of_next(&self, height: u64) -> Option<BlockId> {
        let next = self.by_height.get(height.checked_add(1)?)?;
        self.positions.parent(&next)
    }
}

/// See [`ChainIndex::suspend`].
pub struct Suspension<'a> {
    index: &'a ChainIndex,
    heights: RangeInclusive<u64>,
}

impl Drop for Suspension<'_> {
    fn drop(&mut self) {
        let mut suspended = self.index.suspended.write().unwrap();
        if let Some(pos) = suspended.iter().position(|h| *h == self.heights) {
            suspended.swap_remove(pos);
        }
    }
}

/// The heights a reorg may have replaced under the block at `height`, from the
/// highest.
fn heights_below(height: u64) -> impl Iterator<Item = u64> {
    (height.saturating_sub(REORG_DEPTH)..height).rev()
}

fn heights_above(height: u64) -> impl Iterator<Item = u64> {
    (1..=REORG_DEPTH).filter_map(move |i| height.checked_add(i))
}
