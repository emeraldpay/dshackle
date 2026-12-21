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

//! In-memory LRU cache of the transactions of whole blocks.

use super::recent_entries;
use crate::data::{BlockId, TxContainer};
use moka::sync::Cache;
use std::sync::Arc;

/// Default capacity, in blocks. Smaller than for the others because each entry
/// is all transactions of a block.
const DEFAULT_MAX_BLOCKS: u64 = 16;

/// Transactions of the blocks that aren't known to be on the chain, by the hash
/// of the block.
///
/// Such a block may be replaced by a reorg, and then its transactions are in
/// other blocks now. They still are correct as a part of that block, but not on
/// their own, so they can't be with [the others](super::tx_by_hash::TxByHashCache).
pub struct TxsByBlockCache {
    inner: Cache<BlockId, Arc<[TxContainer]>>,
}

impl TxsByBlockCache {
    pub fn new() -> Self {
        Self {
            inner: recent_entries(DEFAULT_MAX_BLOCKS),
        }
    }

    pub fn get(&self, block: &BlockId) -> Option<Arc<[TxContainer]>> {
        self.inner.get(block)
    }

    pub fn add(&self, block: BlockId, txs: Vec<TxContainer>) {
        self.inner.insert(block, txs.into());
    }
}
