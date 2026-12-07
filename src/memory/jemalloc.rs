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

//! jemalloc as the global allocator, and its stats.

use anyhow::Result;
use tikv_jemalloc_ctl::{epoch, stats};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Memory as the allocator sees it, in bytes.
#[derive(Debug, Clone, Copy)]
pub struct MemoryStats {
    /// In live allocations, i.e., what the app actually uses
    pub allocated: u64,
    /// Physically held by the allocator, including the free pages it hasn't returned to the OS yet
    pub resident: u64,
}

impl MemoryStats {
    /// Read the current stats.
    ///
    /// jemalloc caches the stats and refreshes them only on a new epoch, so it advances the epoch first, which merges
    /// the counters of all arenas. It's cheap enough for a metrics scrape, but not for a hot path.
    pub fn read() -> Result<Self> {
        epoch::advance()?;
        Ok(Self {
            allocated: stats::allocated::read()? as u64,
            resident: stats::resident::read()? as u64,
        })
    }
}
