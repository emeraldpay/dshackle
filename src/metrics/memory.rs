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

//! Gauge of the process memory, as measured by the allocator (`memory_bytes`).
//!
//! The legacy version had the `jvm_memory_*` metrics for it, which make no sense here. The stats are read at scrape
//! time, same as the upstream state, so there is no background task just to keep the gauge fresh.

use crate::memory::MemoryStats;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{IntGaugeVec, Opts};
use std::sync::atomic::{AtomicBool, Ordering};

/// Scrape-time collector of the memory gauge.
pub struct MemoryCollector {
    bytes: IntGaugeVec,
    /// To log a failure to read the stats only once, and not on each scrape
    failed: AtomicBool,
}

impl MemoryCollector {
    pub fn new(prefix: &str) -> Self {
        Self {
            bytes: IntGaugeVec::new(
                Opts::new(
                    format!("{prefix}_memory_bytes"),
                    "Memory of the allocator, in bytes",
                ),
                &["type"],
            )
            .expect("valid metric definition"),
            failed: AtomicBool::new(false),
        }
    }
}

impl Collector for MemoryCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.bytes.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        match MemoryStats::read() {
            Ok(stats) => {
                self.failed.store(false, Ordering::Relaxed);
                self.bytes
                    .with_label_values(&["allocated"])
                    .set(stats.allocated as i64);
                self.bytes
                    .with_label_values(&["resident"])
                    .set(stats.resident as i64);
                self.bytes.collect()
            }
            Err(e) => {
                if !self.failed.swap(true, Ordering::Relaxed) {
                    tracing::warn!("Failed to read memory stats: {}", e);
                }
                // no values are better than the stale ones
                Vec::new()
            }
        }
    }
}
