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

//! Process memory: the allocator used by the app.
//!
//! Dshackle uses jemalloc instead of the system allocator, because the request flow is hard on the glibc one:
//!
//! - each call (a batch item, a `NativeCall` item) is a separate task, and the tasks move between the runtime
//!   workers, so a buffer is often allocated on one thread and freed on another. glibc keeps such freed space cached
//!   in the arena of the thread that allocated it;
//! - an upstream response is buffered as a whole and copied a couple of times on the way to the client, which gives
//!   bursts of large short-lived buffers (blocks, traces, logs) between many small ones (parsed JSON, futures);
//! - the caches keep some of those buffers for a long time, right between the short-lived ones, which fragments the
//!   heap.
//!
//! jemalloc handles the cross-thread frees and such a mix of sizes well. By itself it returns the freed pages to the
//! OS only when the app allocates again, so on Linux it also does it from its background threads, shortly after
//! a burst. That, and replacing the plain `malloc`, are set in `Cargo.toml`.
//!
//! Nothing else is tuned here, and there is no config for it, because jemalloc reads its options on the first
//! allocation, which happens before `main`. They are set with the `MALLOC_CONF` environment variable on Linux
//! (`_RJEM_MALLOC_CONF` elsewhere, where the jemalloc symbols are renamed).
//!
//! jemalloc doesn't build with MSVC, so on Windows it's the system allocator, and no memory stats.

#[cfg(not(target_env = "msvc"))]
mod jemalloc;

#[cfg(not(target_env = "msvc"))]
pub use jemalloc::MemoryStats;
