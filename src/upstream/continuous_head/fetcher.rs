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

//! Getting the blocks skipped by the announced heads, one by one.

use super::source::BlockSource;
use crate::data::{BlockContainer, BlockId};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Limit for one block fetch. A block that slow to fetch is better given up
/// on: the tip is then announced with a gap rather than late.
const FETCH_TIMEOUT: Duration = Duration::from_secs(2);

/// Pauses before each lookup of a block: the first goes out right away, the
/// rest are retries. The routing may settle a lookup on the first answer, even
/// a miss (a remote Dshackle's quorum, Bitcoin's "Block not found"), from a
/// node that doesn't have the block yet: one slightly behind, or still on the
/// old branch of a reorg. Each call starts at the next upstream in the
/// round-robin order, so a retry usually asks another node, and the pause
/// gives a node a moment to import the block.
pub(super) const ATTEMPT_DELAYS: [Duration; 3] = [
    Duration::ZERO,
    Duration::from_millis(50),
    Duration::from_millis(100),
];

/// Fetches the blocks of one walk, within its deadline.
pub struct BlockFetcher<'a> {
    source: &'a dyn BlockSource,
    deadline: Instant,
}

impl<'a> BlockFetcher<'a> {
    pub fn new(source: &'a dyn BlockSource, deadline: Instant) -> Self {
        Self { source, deadline }
    }

    /// A bare head (a remote Dshackle's `ChainHead`) carries no parent hash,
    /// so there is nothing to walk from; looking the block itself up gives it
    /// one.
    pub async fn with_parent(&self, tip: Arc<BlockContainer>) -> Arc<BlockContainer> {
        if tip.parent_hash.is_some() {
            return tip;
        }
        match self
            .block(&tip.hash, tip.height)
            .await
            .and_then(|b| b.parent_hash)
        {
            Some(parent_hash) => Arc::new(BlockContainer {
                parent_hash: Some(parent_hash),
                ..(*tip).clone()
            }),
            None => tip,
        }
    }

    /// The block, retried on a miss while the walk has time left.
    pub async fn block(&self, hash: &BlockId, height: u64) -> Option<BlockContainer> {
        for delay in ATTEMPT_DELAYS {
            if Instant::now() + delay >= self.deadline {
                return None;
            }
            tokio::time::sleep(delay).await;
            if let Some(block) = self.attempt(hash, height).await {
                return Some(block);
            }
        }
        None
    }

    /// One lookup, refusing an answer for a different block: an upstream may
    /// resolve the request any way it likes, and a wrong block would corrupt
    /// the branch.
    async fn attempt(&self, hash: &BlockId, height: u64) -> Option<BlockContainer> {
        let limit = self.deadline.min(Instant::now() + FETCH_TIMEOUT);
        let block = tokio::time::timeout_at(limit, self.source.block_by_hash(hash, height))
            .await
            .ok()??;
        (block.hash == *hash).then_some(block)
    }
}
