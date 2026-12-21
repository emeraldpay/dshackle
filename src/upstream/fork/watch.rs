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

//! The fork watcher: feeds an upstream's blocks to the fork group of its chain.

use super::ForkGroup;
use crate::upstream::head::CurrentHead;
use crate::upstream::id::UpstreamId;
use crate::upstream::state::UpstreamState;
use std::sync::Arc;
use tokio::sync::broadcast::error::RecvError;

/// An upstream as the fork wiring sees it: its id and priority, the head to
/// watch, and the state to record the verdict on.
pub struct ForkMember {
    pub id: UpstreamId,
    pub priority: i32,
    pub head: Arc<CurrentHead>,
    pub state: Arc<UpstreamState>,
}

/// Spawn a task that passes each new block of the `member` to its `group`.
///
/// Unlike the legacy `ForkWatch` — which shared one watcher per chain and only
/// followed the last-registered upstream — every upstream gets its own watcher
/// here, so every upstream's blocks reach the shared fork choice.
pub fn start_fork_watch(member: ForkMember, group: Arc<ForkGroup>) {
    // Not in the task, which may start only after the first block is reported
    let mut blocks = member.head.subscribe_blocks();
    tokio::spawn(async move {
        loop {
            match blocks.recv().await {
                Ok(block) => group.receive(&member, &block).await,
                // The head stream keeps only the latest blocks; missing a few
                // is fine since only the current head matters.
                Err(RecvError::Lagged(skipped)) => {
                    tracing::debug!(upstream = %member.id, skipped, "Fork watch lagged behind head stream");
                }
                Err(RecvError::Closed) => break,
            }
        }
    });
}
