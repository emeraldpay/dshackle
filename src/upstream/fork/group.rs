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

use super::watch::start_fork_watch;
use super::{
    DifficultyForkChoice, ForkChoice, ForkMember, ForkState, ForkStatus, NeverForkChoice,
    PriorityForkChoice, is_pos,
};
use crate::blockchain::TargetBlockchain;
use crate::cache::CachingHead;
use crate::data::BlockContainer;
use crate::metrics;
use crate::upstream::id::UpstreamId;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The fork detection of one chain's upstreams, which may join it at any time
/// (a remote Dshackle connected after the start).
pub struct ForkGroup {
    chain: TargetBlockchain,
    /// The chain's actual fork choice: by priority for a PoS chain, where
    /// difficulty no longer grows, and by difficulty otherwise.
    choice: Arc<dyn ForkChoice>,
    /// The same choice, to register the members with when it's by priority.
    by_priority: Option<Arc<PriorityForkChoice>>,
    /// The verdict while the chain has a single upstream: with nothing to
    /// diverge from, flagging it would only take it out of routing.
    lone: NeverForkChoice,
    members: AtomicUsize,
    /// Receives the blocks of all members once they are judged.
    caching: Arc<CachingHead>,
    /// The upstreams report their blocks at the same time. If another one gets
    /// between the verdict and the caching, the verdict may be not valid anymore.
    judging: Mutex<()>,
}

impl ForkGroup {
    pub fn new(chain: TargetBlockchain, caching: Arc<CachingHead>) -> Arc<Self> {
        let TargetBlockchain::Standard(chain_ref) = chain;
        let (choice, by_priority): (Arc<dyn ForkChoice>, _) = if is_pos(chain_ref) {
            let by_priority = Arc::new(PriorityForkChoice::new());
            (by_priority.clone(), Some(by_priority))
        } else {
            (Arc::new(DifficultyForkChoice::new()), None)
        };
        Arc::new(Self {
            chain,
            choice,
            by_priority,
            lone: NeverForkChoice::new(),
            members: AtomicUsize::new(0),
            caching,
            judging: Mutex::new(()),
        })
    }

    /// Starts watching the member's head for forks.
    pub fn join(self: &Arc<Self>, member: ForkMember) {
        if let Some(by_priority) = &self.by_priority {
            by_priority.add_upstream(
                member.id.clone(),
                member.priority,
                Arc::clone(&member.state),
            );
        }
        self.members.fetch_add(1, Ordering::Relaxed);
        metrics::fork_watch_created(&ForkStatus::METRICS_LABELS, &self.chain);
        start_fork_watch(member, Arc::clone(self));
    }

    /// Judge a new block of the member, record the verdict on its state, and
    /// cache the block accordingly.
    ///
    /// The block goes to the cache from here, and not directly from the head,
    /// because only after the verdict it's known if it can be cached as the
    /// chain's block at its height.
    pub async fn receive(&self, member: &ForkMember, block: &BlockContainer) {
        let _unsettled = self.caching.link(block).await;
        let _judging = self.judging.lock().unwrap();
        let verdict = self.submit(block, &member.id);
        if let Some(status) = verdict {
            metrics::fork_status(status.metrics_label(), &self.chain);
            let fork = status.fork_state();
            member.state.set_fork(fork);
            if let ForkState::Forked { common } = fork {
                tracing::warn!(
                    upstream = %member.id,
                    choice = self.name(),
                    common,
                    "Upstream is forked from the recognized chain"
                );
            }
        }
        if self.is_lone() {
            // Whatever it reports is the chain, even if it's a step back
            self.caching.follow(block);
        } else {
            self.caching.accept(block, verdict);
        }
    }

    fn is_lone(&self) -> bool {
        self.members.load(Ordering::Relaxed) < 2
    }
}

impl ForkChoice for ForkGroup {
    fn submit(&self, block: &BlockContainer, upstream_id: &UpstreamId) -> Option<ForkStatus> {
        // The actual choice sees every block, even while its verdict doesn't
        // count, so it already knows the chain when a second upstream joins.
        let status = self.choice.submit(block, upstream_id);
        let lone_status = self.lone.submit(block, upstream_id);
        if self.is_lone() { lone_status } else { status }
    }

    fn name(&self) -> &'static str {
        if self.is_lone() {
            self.lone.name()
        } else {
            self.choice.name()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::Caches;
    use crate::data::BlockId;
    use crate::upstream::head::CurrentHead;
    use crate::upstream::id::test_id;
    use crate::upstream::state::UpstreamState;
    use emerald_api::proto::common::ChainRef;

    const RECOGNIZED: u64 = 0;

    fn block_id(branch: u64, height: u64) -> BlockId {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&branch.to_be_bytes());
        bytes[24..].copy_from_slice(&height.to_be_bytes());
        BlockId::from_bytes(bytes)
    }

    fn block(branch: u64, parent_branch: u64, height: u64, difficulty: u64) -> BlockContainer {
        BlockContainer {
            hash: block_id(branch, height),
            height,
            parent_hash: Some(block_id(parent_branch, height - 1)),
            total_difficulty: alloy::primitives::U256::from(difficulty),
            timestamp: jiff::Timestamp::UNIX_EPOCH,
            transaction_hashes: vec![],
            json: None,
            header_json: None,
        }
    }

    fn recognized(height: u64) -> BlockContainer {
        block(RECOGNIZED, RECOGNIZED, height, height)
    }

    fn caching(caches: &Arc<Caches>) -> Arc<CachingHead> {
        Arc::new(CachingHead::new(Arc::clone(caches), None))
    }

    /// Healthy (no lag, past block 0), so it can act as the reference.
    fn join(group: &Arc<ForkGroup>, id: &str, priority: i32) -> Arc<CurrentHead> {
        let state = Arc::new(UpstreamState::new());
        state.update(0, Some(100));
        let head = Arc::new(CurrentHead::new());
        group.join(ForkMember {
            id: test_id(id),
            priority,
            head: Arc::clone(&head),
            state,
        });
        head
    }

    /// Wait until the watcher of the reporting upstream has processed the block.
    async fn cached(caches: &Caches, block: &BlockContainer) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while caches.get_block_by_hash(&block.hash).is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("block is not cached");
    }

    #[tokio::test]
    async fn the_very_first_forked_block_is_not_cached_by_height() {
        let caches = Arc::new(Caches::new());
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereum),
            caching(&caches),
        );
        let top = join(&group, "top", 100);
        let low = join(&group, "low", 50);
        for height in 1..=2 {
            top.update_with_block(recognized(height));
            cached(&caches, &recognized(height)).await;
        }
        low.update_with_block(recognized(1));

        let forked = block(2, RECOGNIZED, 2, 2);
        low.update_with_block(forked.clone());
        cached(&caches, &forked).await;

        assert_eq!(caches.get_hash_by_height(2), Some(recognized(2).hash));
    }

    #[tokio::test]
    async fn block_that_could_not_be_judged_is_not_cached_by_height() {
        let caches = Arc::new(Caches::new());
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereum),
            caching(&caches),
        );
        let top = join(&group, "top", 100);
        let low = join(&group, "low", 50);
        top.update_with_block(recognized(1));
        cached(&caches, &recognized(1)).await;
        // A bare head of a Dshackle upstream, on another fork
        let mut unlinked = block(2, RECOGNIZED, 2, 2);
        unlinked.parent_hash = None;

        low.update_with_block(unlinked.clone());
        cached(&caches, &unlinked).await;

        assert_eq!(caches.get_hash_by_height(1), Some(recognized(1).hash));
        assert_eq!(caches.get_hash_by_height(2), None);
    }

    #[tokio::test]
    async fn lighter_pow_branch_does_not_replace_the_heavier_one() {
        let caches = Arc::new(Caches::new());
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainBitcoin),
            caching(&caches),
        );
        let first = join(&group, "first", 0);
        let second = join(&group, "second", 0);
        for height in 100..=103 {
            first.update_with_block(recognized(height));
            cached(&caches, &recognized(height)).await;
        }

        let lighter = block(2, RECOGNIZED, 102, 99);
        second.update_with_block(lighter.clone());
        cached(&caches, &lighter).await;

        for height in 100..=103 {
            assert_eq!(
                caches.get_hash_by_height(height),
                Some(recognized(height).hash)
            );
        }
    }

    /// Such as a chain that has moved to PoS, but isn't treated as one here.
    #[tokio::test]
    async fn head_is_cached_by_height_after_a_gap_when_difficulty_never_grows() {
        let caches = Arc::new(Caches::new());
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereumClassic),
            caching(&caches),
        );
        let first = join(&group, "first", 0);
        join(&group, "second", 0);

        for height in [100, 103] {
            let head = block(RECOGNIZED, RECOGNIZED, height, 1);
            first.update_with_block(head.clone());
            cached(&caches, &head).await;
        }

        assert_eq!(caches.get_hash_by_height(103), Some(recognized(103).hash));
    }

    #[tokio::test]
    async fn upstream_far_behind_keeps_the_known_blocks() {
        let caches = Arc::new(Caches::new());
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereum),
            caching(&caches),
        );
        let top = join(&group, "top", 100);
        let low = join(&group, "low", 50);
        // More than the fork choice keeps track of
        for height in 1..=40 {
            top.update_with_block(recognized(height));
            cached(&caches, &recognized(height)).await;
        }

        // No visible effect to wait for on the first one, because the block is
        // known already, but the second is processed only after it.
        low.update_with_block(recognized(5));
        let next = block(2, RECOGNIZED, 6, 6);
        low.update_with_block(next.clone());
        cached(&caches, &next).await;

        assert_eq!(caches.get_hash_by_height(4), Some(recognized(4).hash));
        assert_eq!(caches.get_hash_by_height(5), Some(recognized(5).hash));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn forked_block_never_wins_over_the_recognized_reported_at_the_same_time() {
        let caches = Arc::new(Caches::new());
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereum),
            caching(&caches),
        );
        let top = join(&group, "top", 100);
        let low = join(&group, "low", 50);

        for height in 1..=2000 {
            let forked = block(height, RECOGNIZED, height, height);
            low.update_with_block(forked.clone());
            top.update_with_block(recognized(height));
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while caches.get_height_by_hash(&forked.hash).is_none()
                    || caches.get_hash_by_height(height) != Some(recognized(height).hash)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "height {height} has {:?} instead of the recognized block",
                    caches.get_hash_by_height(height)
                )
            });
        }
    }

    #[tokio::test]
    async fn lone_upstream_is_never_forked() {
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereum),
            caching(&Arc::new(Caches::new())),
        );
        join(&group, "top", 100);

        assert_eq!(
            group.submit(&recognized(1), &test_id("top")),
            Some(ForkStatus::New)
        );
        // Another chain at the same height, which a lone upstream can't be
        // judged by
        assert_eq!(
            group.submit(&block(1, RECOGNIZED, 1, 1), &test_id("top")),
            Some(ForkStatus::Equal)
        );
        assert_eq!(group.name(), "Never");
    }

    #[tokio::test]
    async fn pos_upstream_joining_later_is_checked_against_the_known_chain() {
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainEthereum),
            caching(&Arc::new(Caches::new())),
        );
        join(&group, "top", 100);
        for height in 1..=3 {
            group.submit(&recognized(height), &test_id("top"));
        }

        join(&group, "low", 50);
        group.submit(&recognized(1), &test_id("low"));
        group.submit(&block(2, RECOGNIZED, 2, 2), &test_id("low"));

        assert_eq!(
            group.submit(&block(2, 2, 3, 3), &test_id("low")),
            Some(ForkStatus::Rejected { common: Some(1) })
        );
    }

    #[tokio::test]
    async fn pow_upstream_joining_later_is_compared_by_difficulty() {
        let group = ForkGroup::new(
            TargetBlockchain::from(ChainRef::ChainBitcoin),
            caching(&Arc::new(Caches::new())),
        );
        join(&group, "first", 0);
        group.submit(&recognized(200), &test_id("first"));

        join(&group, "second", 0);

        assert_eq!(group.name(), "Difficulty");
        assert_eq!(
            group.submit(&recognized(100), &test_id("second")),
            Some(ForkStatus::Fallbehind)
        );
    }
}
