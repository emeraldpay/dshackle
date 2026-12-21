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

//! Cross-upstream fork detection.
//!
//! Each upstream reports its own latest block, but the upstreams may disagree:
//! one can sit on a stale or orphaned chain. A [`ForkChoice`] inspects each new
//! block against what the other upstreams have seen and classifies the upstream
//! with a [`ForkStatus`]. The [`ForkGroup`] of the chain records
//! the verdict as a [`ForkState`] on the upstream's
//! [`UpstreamState`](crate::upstream::state::UpstreamState), and routing keeps
//! a forked upstream away from anything above the fork point.
//!
//! Two strategies, picked by consensus (see [`is_pos`]):
//! - [`DifficultyForkChoice`] for Proof-of-Work — the heaviest chain wins.
//! - [`PriorityForkChoice`] for Proof-of-Stake — divergence from the
//!   highest-priority healthy upstream is a fork.
//!
//! A chain with a single upstream uses [`NeverForkChoice`]: there is nothing
//! to diverge from.

mod difficulty;
mod group;
mod never;
mod priority;
mod watch;

pub use difficulty::DifficultyForkChoice;
pub use group::ForkGroup;
pub use never::NeverForkChoice;
pub use priority::PriorityForkChoice;
pub use watch::ForkMember;

use crate::data::BlockContainer;
use crate::upstream::id::UpstreamId;
use emerald_api::proto::common::ChainRef;

/// How one upstream's latest block relates to the chain's recognized head.
/// Ported from the legacy `ForkChoice.Status`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkStatus {
    /// Reached a new good block ahead of the others.
    New,
    /// Reached a new block the other upstreams haven't seen yet; it may still
    /// be replaced.
    Outrun,
    /// On the same block as the recognized head.
    Equal,
    /// On a known block, but behind the recognized head.
    Fallbehind,
    /// On a chain that diverges from the recognized one — forked. `common` is
    /// the height of the last block both chains share, or none if it's deeper
    /// than what is known of them. In that case the upstream may be not on
    /// another fork but only far behind.
    Rejected { common: Option<u64> },
}

impl ForkStatus {
    /// The `status` metric label of every status, for reports that must cover
    /// the full range.
    pub const METRICS_LABELS: [&str; 5] = ["new", "outrun", "equal", "fallbehind", "rejected"];

    /// The `status` metric label: the legacy enum constant name, in lowercase.
    pub fn metrics_label(&self) -> &'static str {
        match self {
            ForkStatus::New => "new",
            ForkStatus::Outrun => "outrun",
            ForkStatus::Equal => "equal",
            ForkStatus::Fallbehind => "fallbehind",
            ForkStatus::Rejected { .. } => "rejected",
        }
    }

    pub fn fork_state(&self) -> ForkState {
        match self {
            // Genesis is the only block known to be shared
            ForkStatus::Rejected { common } => ForkState::Forked {
                common: common.unwrap_or(0),
            },
            _ => ForkState::OnChain,
        }
    }
}

/// Where an upstream stands against the recognized chain, as its last block
/// was judged. A forked upstream isn't wrong about everything: below the fork
/// point its chain is the recognized one, so it still serves reads there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkState {
    OnChain,
    /// Diverged from the recognized chain after the block at `common`.
    Forked {
        common: u64,
    },
}

impl ForkState {
    /// Whether the upstream's block at `height` is on the recognized chain.
    pub fn agrees_at(&self, height: u64) -> bool {
        match self {
            ForkState::OnChain => true,
            ForkState::Forked { common } => height <= *common,
        }
    }

    pub fn is_forked(&self) -> bool {
        matches!(self, ForkState::Forked { .. })
    }
}

/// Evaluates whether an upstream's latest block keeps it on the recognized
/// chain. One instance is shared per blockchain; every upstream's fork watcher
/// submits its blocks to it, so the choice sees the whole picture.
pub trait ForkChoice: Send + Sync {
    /// Classify `block` reported by the upstream identified by `upstream_id`.
    /// `None` when the block carries too little to judge, in which case the
    /// upstream keeps its previous verdict.
    fn submit(&self, block: &BlockContainer, upstream_id: &UpstreamId) -> Option<ForkStatus>;

    /// Name of the strategy, for logging.
    fn name(&self) -> &'static str;
}

/// Whether a chain uses Proof-of-Stake consensus. PoS chains can't be ordered
/// by cumulative difficulty, so they use priority-based fork detection.
/// Mirrors the legacy `ChainOptions.isPos`.
pub fn is_pos(chain: ChainRef) -> bool {
    matches!(
        chain,
        ChainRef::ChainEthereum
            | ChainRef::ChainGoerli
            | ChainRef::ChainHolesky
            | ChainRef::ChainHoodi
            | ChainRef::ChainSepolia
    )
}
