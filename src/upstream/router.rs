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

//! Routes a single JSON-RPC request through a list of candidate upstreams,
//! driven by a `CallQuorum` policy.
//!
//! Counterpart of the legacy `QuorumRpcReader`:
//!
//! 1. Caller picks the candidate list (using a `Multistream` selector matched
//!    to the quorum's [`SelectorHint`](super::quorum::SelectorHint)).
//! 2. Router calls the candidates in their order, feeding each outcome to the
//!    quorum. The quorum tells how many to call at the same time: most need
//!    just one answer, but a broadcast goes to several upstreams at once.
//! 3. Loop stops as soon as `is_resolved` or `is_failed` returns true, or
//!    when the candidate list is exhausted.
//! 4. `close()` runs, then the quorum's accumulated outcome is returned.
//!
//! There is no separate retry cap — each quorum carries its own termination
//! logic (`AlwaysQuorum` stops on first success, `BroadcastQuorum` stops at
//! the configured count, etc.).

use crate::blockchain::TargetBlockchain;
use crate::jsonrpc::{JsonRpcRequest, JsonRpcResponse};
use crate::upstream::id::UpstreamId;
use crate::upstream::quorum::{CallQuorum, QuorumOutcome};
use crate::upstream::traits::{RpcUpstream, UpstreamError};
use futures::stream::{FuturesUnordered, StreamExt};
use std::sync::Arc;

/// A response accepted by the quorum, together with the id of the upstream
/// that produced it (needed to attribute the response, e.g. for signing).
#[derive(Debug)]
pub struct Routed {
    pub response: JsonRpcResponse,
    pub source: Option<UpstreamId>,
}

/// Execute `request` against the given `candidates` using the given quorum
/// strategy. `chain` attributes the selection metrics (legacy `select.tried`).
///
/// `candidates` should already be filtered to those the quorum is willing to
/// consider — typically obtained from `Multistream::select_for(quorum.selector())`.
pub async fn route(
    chain: &TargetBlockchain,
    candidates: Vec<Arc<dyn RpcUpstream>>,
    mut quorum: Box<dyn CallQuorum>,
    request: &JsonRpcRequest,
) -> Result<Routed, UpstreamError> {
    quorum.set_total_upstreams(candidates.len());

    if candidates.is_empty() {
        crate::metrics::select_tried(chain, 0);
        return Err(UpstreamError::Transport(
            "no available upstream for request".into(),
        ));
    }

    quorum.set_order(&candidates);

    let mut tried = 0;
    let mut limit_reached = false;
    let mut candidates = candidates.into_iter();
    let mut calls = FuturesUnordered::new();
    loop {
        while calls.len() < quorum.answers_needed()
            && let Some(upstream) = candidates.next()
        {
            calls.push(async move { (upstream.call(request).await, upstream) });
        }
        let Some((result, upstream)) = calls.next().await else {
            break;
        };
        match result {
            // Refused by our own request limits before anything was sent.
            // Recording it would spend one of the quorum's tries (e.g. the
            // three of `NonEmptyQuorum`) on an upstream that was never asked.
            // Unrecorded, it leaves its place to the next candidate.
            Err(UpstreamError::LimitReached) => {
                limit_reached = true;
                continue;
            }
            Ok(response) => {
                quorum.record_response(response, upstream.as_ref());
            }
            Err(err) => {
                quorum.record_error(&err, upstream.as_ref());
            }
        }
        tried += 1;
        if quorum.is_resolved() || quorum.is_failed() {
            break;
        }
    }
    crate::metrics::select_tried(chain, tried);

    quorum.close();

    match quorum.take_outcome() {
        QuorumOutcome::Resolved(r) => Ok(Routed {
            response: r,
            source: quorum.resolved_by().cloned(),
        }),
        QuorumOutcome::Failed(e) => Err(e),
        QuorumOutcome::Empty if limit_reached => Err(UpstreamError::LimitReached),
        QuorumOutcome::Empty => Err(UpstreamError::Transport(
            "no upstream produced a response".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream::availability::UpstreamAvailability;
    use crate::upstream::head::{Head, NoHead};
    use crate::upstream::quorum::{AlwaysQuorum, BroadcastQuorum, NonEmptyQuorum};
    use crate::upstream::state::UpstreamState;
    use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};
    use std::time::Duration;
    use tokio::sync::Barrier;

    /// Mock upstream that returns a scripted sequence of outcomes.
    struct ScriptedUpstream {
        label: UpstreamId,
        availability: AtomicU8,
        calls: AtomicU32,
        outcomes: std::sync::Mutex<Vec<Result<String, UpstreamError>>>,
        latency: Duration,
        state: Arc<UpstreamState>,
    }

    impl ScriptedUpstream {
        fn new(label: &str, outcomes: Vec<Result<String, UpstreamError>>) -> Arc<Self> {
            Self::with_latency(label, Duration::ZERO, outcomes)
        }

        fn with_latency(
            label: &str,
            latency: Duration,
            outcomes: Vec<Result<String, UpstreamError>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                label: label.parse().unwrap(),
                availability: AtomicU8::new(UpstreamAvailability::Ok as u8),
                calls: AtomicU32::new(0),
                outcomes: std::sync::Mutex::new(outcomes),
                latency,
                state: Arc::new(UpstreamState::new()),
            })
        }

        fn ok(label: &str, body: &str) -> Arc<Self> {
            Self::new(label, vec![Ok(body.to_string())])
        }

        fn err(label: &str, err: UpstreamError) -> Arc<Self> {
            Self::new(label, vec![Err(err)])
        }

        fn call_count(&self) -> u32 {
            self.calls.load(Ordering::Relaxed)
        }
    }

    #[async_trait::async_trait]
    impl RpcUpstream for ScriptedUpstream {
        async fn call(&self, _: &JsonRpcRequest) -> Result<JsonRpcResponse, UpstreamError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if !self.latency.is_zero() {
                tokio::time::sleep(self.latency).await;
            }
            let mut outcomes = self.outcomes.lock().unwrap();
            let outcome = if outcomes.len() > 1 {
                outcomes.remove(0)
            } else {
                outcomes.last().cloned().unwrap()
            };
            match outcome {
                Ok(body) => Ok(serde_json::from_str(&body).unwrap()),
                Err(e) => Err(e),
            }
        }
        fn id(&self) -> &UpstreamId {
            &self.label
        }
        fn availability(&self) -> UpstreamAvailability {
            UpstreamAvailability::from_u8(self.availability.load(Ordering::Relaxed))
        }
        fn head(&self) -> &dyn Head {
            &NoHead
        }
        fn lag(&self) -> Option<u64> {
            None
        }
        fn state(&self) -> &Arc<UpstreamState> {
            &self.state
        }
    }

    /// Answers only once all the parties of the barrier are being called, i.e.
    /// never when the upstreams are called one after another.
    struct SimultaneousUpstream {
        inner: Arc<ScriptedUpstream>,
        barrier: Arc<Barrier>,
    }

    #[async_trait::async_trait]
    impl RpcUpstream for SimultaneousUpstream {
        async fn call(&self, request: &JsonRpcRequest) -> Result<JsonRpcResponse, UpstreamError> {
            let result = self.inner.call(request).await;
            self.barrier.wait().await;
            result
        }
        fn id(&self) -> &UpstreamId {
            self.inner.id()
        }
        fn availability(&self) -> UpstreamAvailability {
            self.inner.availability()
        }
        fn head(&self) -> &dyn Head {
            self.inner.head()
        }
        fn lag(&self) -> Option<u64> {
            self.inner.lag()
        }
        fn state(&self) -> &Arc<UpstreamState> {
            self.inner.state()
        }
    }

    /// Makes the upstreams answer only when `parties` of them are called at once.
    fn simultaneous(probes: &[Arc<ScriptedUpstream>], parties: usize) -> Vec<Arc<dyn RpcUpstream>> {
        let barrier = Arc::new(Barrier::new(parties));
        probes
            .iter()
            .map(|p| {
                Arc::new(SimultaneousUpstream {
                    inner: p.clone(),
                    barrier: barrier.clone(),
                }) as Arc<dyn RpcUpstream>
            })
            .collect()
    }

    async fn broadcast(candidates: Vec<Arc<dyn RpcUpstream>>) -> Result<Routed, UpstreamError> {
        let request = JsonRpcRequest::new(
            1,
            "eth_sendRawTransaction".into(),
            serde_json::json!(["0x"]),
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            route(
                &test_chain(),
                candidates,
                Box::new(BroadcastQuorum::new()),
                &request,
            ),
        )
        .await
        .expect("upstreams are called one after another")
    }

    fn call_counts(probes: &[Arc<ScriptedUpstream>]) -> Vec<u32> {
        probes.iter().map(|p| p.call_count()).collect()
    }

    const TXID: &str = r#"{"jsonrpc":"2.0","id":1,"result":"0xtxid"}"#;

    fn test_chain() -> TargetBlockchain {
        TargetBlockchain::Standard(emerald_api::proto::common::ChainRef::ChainEthereum)
    }

    fn dummy_request() -> JsonRpcRequest {
        JsonRpcRequest::new(1, "eth_blockNumber".into(), serde_json::json!([]))
    }

    fn vec_of(probes: &[Arc<ScriptedUpstream>]) -> Vec<Arc<dyn RpcUpstream>> {
        probes
            .iter()
            .map(|p| p.clone() as Arc<dyn RpcUpstream>)
            .collect()
    }

    #[tokio::test]
    async fn returns_first_successful_response() {
        let a = ScriptedUpstream::ok("up-a", r#"{"jsonrpc":"2.0","id":1,"result":"0xa"}"#);
        let b = ScriptedUpstream::ok("up-b", r#"{"jsonrpc":"2.0","id":1,"result":"0xb"}"#);

        let resp = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await
        .unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xa""#);
        assert_eq!(resp.source.map(|s| s.to_string()), Some("up-a".to_string()));
        assert_eq!(a.call_count(), 1);
        assert_eq!(b.call_count(), 0);
    }

    #[tokio::test]
    async fn falls_through_connection_error_to_next_upstream() {
        let a = ScriptedUpstream::err("up-a", UpstreamError::HttpStatus(429));
        let b = ScriptedUpstream::ok("up-b", r#"{"jsonrpc":"2.0","id":1,"result":"0xb"}"#);

        let resp = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await
        .unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xb""#);
        assert_eq!(a.call_count(), 1);
        assert_eq!(b.call_count(), 1);
    }

    #[tokio::test]
    async fn definitive_error_stops_routing() {
        let a = ScriptedUpstream::err("up-a", UpstreamError::InvalidResponse("garbage".into()));
        let b = ScriptedUpstream::ok("up-b", r#"{"jsonrpc":"2.0","id":1,"result":"0xb"}"#);

        let result = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await;

        assert!(matches!(result, Err(UpstreamError::InvalidResponse(_))));
        assert_eq!(a.call_count(), 1);
        assert_eq!(b.call_count(), 0);
    }

    #[tokio::test]
    async fn surfaces_deferred_error_when_all_fail() {
        let a = ScriptedUpstream::err("up-a", UpstreamError::HttpStatus(429));
        let b = ScriptedUpstream::err("up-b", UpstreamError::HttpStatus(503));

        let err = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, UpstreamError::HttpStatus(_)));
    }

    #[tokio::test]
    async fn upstream_at_its_limit_does_not_spend_a_quorum_try() {
        let a = ScriptedUpstream::err("up-a", UpstreamError::LimitReached);
        let b = ScriptedUpstream::ok("up-b", r#"{"jsonrpc":"2.0","id":1,"result":"0xb"}"#);

        let resp = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(NonEmptyQuorum::with_max_tries(1)),
            &dummy_request(),
        )
        .await
        .unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xb""#);
        assert_eq!(resp.source.map(|s| s.to_string()), Some("up-b".to_string()));
    }

    #[tokio::test]
    async fn every_upstream_at_its_limit_reports_the_limit() {
        let a = ScriptedUpstream::err("up-a", UpstreamError::LimitReached);
        let b = ScriptedUpstream::err("up-b", UpstreamError::LimitReached);

        let err = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, UpstreamError::LimitReached));
    }

    #[tokio::test]
    async fn upstream_error_wins_over_limit_reached() {
        // The error of an upstream that was actually called says more about
        // why the request failed than another one's spent budget.
        let a = ScriptedUpstream::err("up-a", UpstreamError::HttpStatus(503));
        let b = ScriptedUpstream::err("up-b", UpstreamError::LimitReached);

        let err = route(
            &test_chain(),
            vec_of(&[a.clone(), b.clone()]),
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, UpstreamError::HttpStatus(503)));
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_calls_three_upstreams_at_once() {
        let probes = ["up-a", "up-b", "up-c", "up-d"].map(|id| ScriptedUpstream::ok(id, TXID));

        let resp = broadcast(simultaneous(&probes, 3)).await.unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xtxid""#);
        assert_eq!(call_counts(&probes), vec![1, 1, 1, 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_uses_all_upstreams_when_fewer_than_target() {
        let probes = ["up-a", "up-b"].map(|id| ScriptedUpstream::ok(id, TXID));

        let resp = broadcast(simultaneous(&probes, 2)).await.unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xtxid""#);
        assert_eq!(call_counts(&probes), vec![1, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_replaces_upstream_at_its_limit() {
        let limited = ScriptedUpstream::err("up-a", UpstreamError::LimitReached);
        let probes = ["up-b", "up-c", "up-d", "up-e"].map(|id| ScriptedUpstream::ok(id, TXID));
        let mut candidates = vec_of(&[limited]);
        candidates.extend(simultaneous(&probes, 3));

        let resp = broadcast(candidates).await.unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xtxid""#);
        assert_eq!(call_counts(&probes), vec![1, 1, 1, 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_returns_txid_when_others_fail() {
        let probes = [
            ScriptedUpstream::err("up-a", UpstreamError::HttpStatus(503)),
            ScriptedUpstream::ok(
                "up-b",
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}"#,
            ),
            ScriptedUpstream::ok("up-c", TXID),
        ];

        let resp = broadcast(simultaneous(&probes, 3)).await.unwrap();

        assert_eq!(resp.response.result.unwrap().get(), r#""0xtxid""#);
        assert_eq!(resp.source.map(|s| s.to_string()), Some("up-c".to_string()));
    }

    fn rejected(status: u16, message: &str) -> UpstreamError {
        UpstreamError::Rejected {
            status,
            error: serde_json::from_value(serde_json::json!({"code": -26, "message": message}))
                .unwrap(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_prefers_rejection_over_connection_failure() {
        // The failures surround the rejection both in the order of candidates
        // and in time, so neither being first nor being last can decide it
        let probes = [
            ScriptedUpstream::err("up-a", rejected(429, "too many requests")),
            ScriptedUpstream::with_latency(
                "up-b",
                Duration::from_millis(100),
                vec![Err(rejected(500, "Already Spent"))],
            ),
            ScriptedUpstream::with_latency(
                "up-c",
                Duration::from_secs(1),
                vec![Err(UpstreamError::Transport("timeout".into()))],
            ),
        ];

        let err = broadcast(vec_of(&probes)).await.unwrap_err();

        assert_eq!(err.to_string(), "Already Spent");
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_reports_rejection_of_first_candidate() {
        let error = |code: i32, message: &str| {
            Ok(serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": message}
            })
            .to_string())
        };
        let probes = [
            ScriptedUpstream::with_latency(
                "up-a",
                Duration::from_millis(80),
                vec![error(-32000, "insufficient funds")],
            ),
            ScriptedUpstream::with_latency(
                "up-b",
                Duration::from_millis(10),
                vec![error(-32601, "method not found")],
            ),
        ];

        let resp = broadcast(vec_of(&probes)).await.unwrap();

        assert_eq!(resp.response.error.unwrap().message, "insufficient funds");
        assert_eq!(resp.source.map(|s| s.to_string()), Some("up-a".to_string()));
    }

    #[tokio::test]
    async fn returns_transport_error_when_no_candidates() {
        let err = route(
            &test_chain(),
            vec![],
            Box::new(AlwaysQuorum::new()),
            &dummy_request(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, UpstreamError::Transport(_)));
    }
}
