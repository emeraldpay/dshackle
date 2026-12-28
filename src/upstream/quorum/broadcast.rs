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

//! `BroadcastQuorum` — submit a transaction to multiple upstreams to maximize
//! propagation, then return the first txid we got back (or, if no upstream
//! accepted it, the most informative error response).
//!
//! Used for `eth_sendRawTransaction` and `sendrawtransaction`. The upstreams
//! are called in parallel, so a slow one doesn't delay the others. After
//! `target_calls` upstreams have been attempted, the quorum resolves with
//! whichever response is most useful to the client.

use crate::jsonrpc::JsonRpcResponse;
use crate::upstream::id::UpstreamId;
use crate::upstream::quorum::{CallQuorum, QuorumOutcome, is_unavailable_status};
use crate::upstream::traits::{RpcUpstream, UpstreamError};
use std::sync::Arc;

const DEFAULT_TARGET: usize = 3;

/// How much a refusal tells the client about the transaction, the most
/// useful first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum RefusalKind {
    /// The node processed the call, and this is its answer, e.g. "nonce too low".
    Answered,
    /// The call failed on the way (timeout, rate limit, etc.), and it's not
    /// known what the node thinks of the transaction.
    NotProcessed,
}

impl From<&UpstreamError> for RefusalKind {
    fn from(error: &UpstreamError) -> Self {
        match error {
            // Bitcoin nodes send their reason with HTTP 500, but the same
            // error with a status like 429 comes from the provider
            UpstreamError::Rejected { status, .. } if !is_unavailable_status(*status) => {
                RefusalKind::Answered
            }
            _ => RefusalKind::NotProcessed,
        }
    }
}

/// An outcome without a txid. It's what the client gets if no upstream
/// accepted the transaction.
struct Refusal {
    kind: RefusalKind,
    /// Position of the upstream in the order of preference.
    position: usize,
    outcome: Result<(JsonRpcResponse, UpstreamId), UpstreamError>,
}

/// Broadcasts to up to `target_calls` upstreams; resolves once that many
/// have answered. Follows the legacy `BroadcastQuorum`, except that legacy sent
/// to the next upstream only after the previous one had answered.
pub struct BroadcastQuorum {
    target_calls: usize,
    calls: usize,
    /// First successful txid response, kept verbatim to forward to the client.
    txid_response: Option<(JsonRpcResponse, UpstreamId)>,
    resolved_source: Option<UpstreamId>,
    /// The most useful of the refusals so far.
    refusal: Option<Refusal>,
    /// The upstreams from the most to the least preferred.
    order: Vec<UpstreamId>,
}

impl BroadcastQuorum {
    /// Construct a broadcast quorum with the default target of 3 upstreams.
    pub fn new() -> Self {
        Self::with_target(DEFAULT_TARGET)
    }

    /// Construct a broadcast quorum with a custom target. The actual number
    /// of attempts is clamped to the available upstream count by
    /// `set_total_upstreams`.
    pub fn with_target(target_calls: usize) -> Self {
        Self {
            target_calls: target_calls.max(1),
            calls: 0,
            txid_response: None,
            resolved_source: None,
            refusal: None,
            order: Vec::new(),
        }
    }

    /// Keep the refusal if it's more useful than the current one. The time it
    /// came doesn't matter: the slowest upstream is often just a timeout, and
    /// the fastest one may be a fallback that doesn't support the method.
    fn record_refusal(
        &mut self,
        kind: RefusalKind,
        upstream: &UpstreamId,
        outcome: Result<(JsonRpcResponse, UpstreamId), UpstreamError>,
    ) {
        let position = self
            .order
            .iter()
            .position(|id| id == upstream)
            .unwrap_or(self.order.len());
        if self
            .refusal
            .as_ref()
            .is_none_or(|current| (kind, position) < (current.kind, current.position))
        {
            self.refusal = Some(Refusal {
                kind,
                position,
                outcome,
            });
        }
    }
}

impl Default for BroadcastQuorum {
    fn default() -> Self {
        Self::new()
    }
}

impl CallQuorum for BroadcastQuorum {
    fn set_total_upstreams(&mut self, total: usize) {
        self.target_calls = self.target_calls.min(total).max(1);
    }

    fn set_order(&mut self, upstreams: &[Arc<dyn RpcUpstream>]) {
        self.order = upstreams.iter().map(|u| u.id().clone()).collect();
    }

    fn reads_chain(&self) -> bool {
        false
    }

    fn record_response(&mut self, response: JsonRpcResponse, upstream: &dyn RpcUpstream) {
        self.calls += 1;
        // A successful broadcast returns the txid as a JSON string; anything
        // else (error response, non-string result) is a refusal.
        let source = upstream.id().clone();
        if response.result_as_string().is_none() {
            self.record_refusal(RefusalKind::Answered, upstream.id(), Ok((response, source)));
        } else if self.txid_response.is_none() {
            self.txid_response = Some((response, source));
        }
    }

    fn record_error(&mut self, error: &UpstreamError, upstream: &dyn RpcUpstream) {
        self.calls += 1;
        self.record_refusal(error.into(), upstream.id(), Err(error.clone()));
    }

    fn is_resolved(&self) -> bool {
        self.calls >= self.target_calls && self.txid_response.is_some()
    }

    fn is_failed(&self) -> bool {
        // Only "failed" once we've made all the attempts and none gave a txid.
        self.calls >= self.target_calls && self.txid_response.is_none()
    }

    fn answers_needed(&self) -> usize {
        self.target_calls.saturating_sub(self.calls)
    }

    fn take_outcome(&mut self) -> QuorumOutcome {
        if let Some((r, source)) = self.txid_response.take() {
            self.resolved_source = Some(source);
            return QuorumOutcome::Resolved(r);
        }
        match self.refusal.take().map(|r| r.outcome) {
            Some(Ok((r, source))) => {
                self.resolved_source = Some(source);
                QuorumOutcome::Resolved(r)
            }
            Some(Err(e)) => QuorumOutcome::Failed(e),
            None => QuorumOutcome::Empty,
        }
    }

    fn resolved_by(&self) -> Option<&UpstreamId> {
        self.resolved_source.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsonrpc::JsonRpcRequest;
    use crate::upstream::availability::UpstreamAvailability;
    use crate::upstream::head::{Head, NoHead};
    use crate::upstream::state::UpstreamState;

    static MOCK_STATE: std::sync::LazyLock<Arc<UpstreamState>> =
        std::sync::LazyLock::new(|| Arc::new(UpstreamState::new()));

    struct StubUpstream;

    #[async_trait::async_trait]
    impl RpcUpstream for StubUpstream {
        async fn call(&self, _: &JsonRpcRequest) -> Result<JsonRpcResponse, UpstreamError> {
            unimplemented!()
        }
        fn id(&self) -> &UpstreamId {
            crate::upstream::id::stub_id()
        }
        fn availability(&self) -> UpstreamAvailability {
            UpstreamAvailability::Ok
        }
        fn head(&self) -> &dyn Head {
            &NoHead
        }
        fn lag(&self) -> Option<u64> {
            None
        }
        fn state(&self) -> &Arc<UpstreamState> {
            &MOCK_STATE
        }
    }

    fn parse(body: &str) -> JsonRpcResponse {
        serde_json::from_str(body).unwrap()
    }

    #[test]
    fn resolves_after_target_calls_with_txid() {
        let mut q = BroadcastQuorum::with_target(2);
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xdeadbeef"}"#),
            &StubUpstream,
        );
        assert!(!q.is_resolved(), "needs all calls before resolving");
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xdeadbeef"}"#),
            &StubUpstream,
        );
        assert!(q.is_resolved());

        match q.take_outcome() {
            QuorumOutcome::Resolved(r) => {
                assert_eq!(r.result.unwrap().get(), r#""0xdeadbeef""#);
            }
            _ => panic!("expected Resolved"),
        }
    }

    #[test]
    fn first_txid_wins_even_if_others_error() {
        let mut q = BroadcastQuorum::with_target(2);
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xtxid"}"#),
            &StubUpstream,
        );
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}"#),
            &StubUpstream,
        );

        match q.take_outcome() {
            QuorumOutcome::Resolved(r) => {
                assert_eq!(r.result.unwrap().get(), r#""0xtxid""#);
            }
            _ => panic!("expected Resolved with txid"),
        }
    }

    #[test]
    fn forwards_error_response_when_no_upstream_accepted() {
        let mut q = BroadcastQuorum::with_target(2);
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"nonce too low"}}"#),
            &StubUpstream,
        );
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"nonce too low"}}"#),
            &StubUpstream,
        );
        assert!(q.is_failed());

        match q.take_outcome() {
            QuorumOutcome::Resolved(r) => {
                // Forwarded so the client sees the upstream's actual error message.
                assert_eq!(r.error.unwrap().message, "nonce too low");
            }
            _ => panic!("expected Resolved with the error response forwarded"),
        }
    }

    #[test]
    fn falls_back_to_transport_error_when_all_calls_fail() {
        let mut q = BroadcastQuorum::with_target(2);
        q.record_error(&UpstreamError::HttpStatus(503), &StubUpstream);
        q.record_error(&UpstreamError::HttpStatus(503), &StubUpstream);
        assert!(q.is_failed());

        match q.take_outcome() {
            QuorumOutcome::Failed(UpstreamError::HttpStatus(503)) => {}
            _ => panic!("expected transport failure"),
        }
    }

    #[test]
    fn target_clamped_to_total_upstreams() {
        let mut q = BroadcastQuorum::with_target(10);
        q.set_total_upstreams(2);

        // Only two responses needed
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xtxid"}"#),
            &StubUpstream,
        );
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xtxid"}"#),
            &StubUpstream,
        );
        assert!(q.is_resolved());
    }

    #[test]
    fn captures_success_after_prior_error_response() {
        // Legacy "Use first valid": the first upstream returned an error,
        // the second returned a txid, the third errored. The txid still wins.
        let mut q = BroadcastQuorum::with_target(3);
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"Internal"}}"#),
            &StubUpstream,
        );
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xtxid"}"#),
            &StubUpstream,
        );
        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"Nonce too low"}}"#),
            &StubUpstream,
        );
        assert!(q.is_resolved());

        match q.take_outcome() {
            QuorumOutcome::Resolved(r) => {
                assert_eq!(r.result.unwrap().get(), r#""0xtxid""#);
            }
            _ => panic!("expected Resolved with txid"),
        }
    }

    #[test]
    fn target_clamped_to_at_least_one() {
        let mut q = BroadcastQuorum::with_target(3);
        q.set_total_upstreams(0);

        q.record_response(
            parse(r#"{"jsonrpc":"2.0","id":1,"result":"0xtxid"}"#),
            &StubUpstream,
        );
        assert!(q.is_resolved());
    }
}
