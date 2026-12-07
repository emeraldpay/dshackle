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

//! JSON-RPC over WebSocket for the proxy.
//!
//! Serves the same `/<route-id>` endpoints as the HTTP proxy, over a persistent
//! WebSocket connection. Each text frame is one JSON-RPC request: plain calls
//! go through the shared call path, while `eth_subscribe` / `eth_unsubscribe`
//! drive server-pushed [`EgressSubscription`] streams. Ports the legacy
//! `WebsocketHandler`.

use super::ProxyRoute;
use super::handler;
use super::protocol::{self, BodyKind, ProxyRequest};
use crate::logs;
use crate::logs::access;
use crate::metrics::{self, ApiMethod, DownstreamProtocol, RequestStatus};
use crate::upstream::egress::EgressError;
use futures::{SinkExt, StreamExt};
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use warp::ws::{Message, WebSocket};

const METHOD_SUBSCRIBE: &str = "eth_subscribe";
const METHOD_UNSUBSCRIBE: &str = "eth_unsubscribe";

/// Code returned for a subscription request that can't be served.
const CODE_METHOD_NOT_FOUND: i64 = -32601;

/// Bound on per-connection buffered outbound messages. A slow or stalled
/// reader fills this and then back-pressures its producers — request tasks and
/// subscription pumps block on send — instead of letting the queue grow without
/// limit (the legacy reactive pipeline applied backpressure the same way). Big
/// enough to absorb normal bursts (batched responses, a head fan-out across a
/// few subscriptions) without stalling a healthy client.
const OUTBOUND_CHANNEL_CAPACITY: usize = 256;

/// Connection-independent subscription id counter. The legacy proxy keeps one
/// `AtomicLong` per handler instance (effectively global); a process-wide
/// counter keeps ids unique across connections too. Hex-encoded, matching
/// `Long.toString(16)`.
static NEXT_SUBSCRIPTION_ID: AtomicU64 = AtomicU64::new(1);

fn next_subscription_id() -> String {
    format!("{:x}", NEXT_SUBSCRIPTION_ID.fetch_add(1, Ordering::Relaxed))
}

/// Serve one accepted WebSocket connection until the client disconnects.
///
/// Plain calls are processed concurrently (one task per frame, matching the
/// legacy `flatMap`) and answered as they complete. A single writer task owns
/// the sink, so request responses and subscription pushes never race on it, and
/// the bounded channel back-pressures producers when the client can't keep up.
/// The per-connection subscription registry is touched only by this read loop,
/// so it needs no locking.
pub async fn serve(socket: WebSocket, route: Arc<ProxyRoute>, ctx: Arc<logs::IngressContext>) {
    let (mut sink, mut stream) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(OUTBOUND_CHANNEL_CAPACITY);

    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    // Active subscriptions on this connection: id -> handle to its pump task.
    let mut subscriptions: HashMap<String, AbortHandle> = HashMap::new();

    while let Some(frame) = stream.next().await {
        let msg = match frame {
            Ok(msg) => msg,
            // Connection error or reset: stop reading.
            Err(_) => break,
        };
        if msg.is_close() {
            break;
        }
        // Only data frames carry requests; warp answers ping/pong itself.
        if !msg.is_text() && !msg.is_binary() {
            continue;
        }

        // Malformed input and batches are silently ignored, as the legacy proxy
        // does ("that's what other Ethereum servers do").
        let Some(req) = parse_single(msg.as_bytes()) else {
            continue;
        };

        match req.method.as_str() {
            METHOD_SUBSCRIBE => {
                handle_subscribe(&route, &req, &out_tx, &mut subscriptions, &ctx).await
            }
            METHOD_UNSUBSCRIBE => handle_unsubscribe(&req, &out_tx, &mut subscriptions).await,
            _ => {
                // Plain call: run it off the read loop so a slow upstream never
                // blocks later frames on this connection.
                let multistream = Arc::clone(&route.multistream);
                let chain = route.chain;
                let out_tx = out_tx.clone();
                let ctx = Arc::clone(&ctx);
                tokio::spawn(logs::with_context((*ctx).clone(), async move {
                    let access = handler::AccessMeta::new(logs::Channel::WsJsonRpc, ctx);
                    let response = handler::run(
                        &multistream,
                        DownstreamProtocol::WsJsonRpc,
                        &chain,
                        req,
                        access.as_ref(),
                        0,
                    )
                    .await;
                    let _ = out_tx.send(Message::text(response.into_text())).await;
                }));
            }
        }
    }

    // Stop all subscription pumps, then let the writer drain once the in-flight
    // call tasks (which hold their own sender clones) finish.
    for (_, handle) in subscriptions.drain() {
        handle.abort();
    }
    drop(out_tx);
    let _ = writer.await;
}

/// Parse one frame as a single JSON-RPC request, or `None` for anything to
/// ignore (a batch — unsupported over WS — or malformed input).
fn parse_single(bytes: &[u8]) -> Option<ProxyRequest> {
    if !matches!(protocol::detect_kind(bytes), Ok(BodyKind::Single)) {
        return None;
    }
    let value = protocol::parse_body(bytes).ok()?;
    protocol::validate_item(value).ok()
}

/// Start a subscription: respond with its id, then pump its events back wrapped
/// in the `eth_subscription` envelope.
async fn handle_subscribe(
    route: &ProxyRoute,
    req: &ProxyRequest,
    out_tx: &mpsc::Sender<Message>,
    subscriptions: &mut HashMap<String, AbortHandle>,
    ctx: &Arc<logs::IngressContext>,
) {
    let started = std::time::Instant::now();
    let record = |status: RequestStatus| {
        metrics::downstream_request(
            DownstreamProtocol::WsJsonRpc,
            ApiMethod::NativeSubscribe,
            Some(&route.chain),
            status,
            Some(started.elapsed()),
        );
    };

    // A malformed subscribe (no topic, or too many params) is ignored, matching
    // the legacy `splitMethodParams` returning null.
    let Some((topic, params)) = subscribe_params(&req.params) else {
        record(RequestStatus::Error);
        return;
    };

    let Some(egress) = &route.egress else {
        record(RequestStatus::Error);
        let _ = out_tx
            .send(Message::text(protocol::build_error(
                &req.id,
                CODE_METHOD_NOT_FOUND,
                "Subscriptions are not supported for this blockchain".to_string(),
                None,
            )))
            .await;
        return;
    };

    match egress.subscribe(&topic, params) {
        Ok(mut stream) => {
            record(RequestStatus::Success);
            let sub_id = next_subscription_id();
            // The id response must precede any pushed event; the channel is FIFO
            // and this enqueues before the pump task is spawned.
            let _ = out_tx
                .send(Message::text(protocol::build_success_value(
                    &req.id,
                    serde_json::Value::String(sub_id.clone()),
                )))
                .await;

            let out = out_tx.clone();
            let id = sub_id.clone();
            let ctx = Arc::clone(ctx);
            let chain = route.chain;
            let handle = tokio::spawn(async move {
                while let Some(event) = stream.next().await {
                    // Bad event JSON or a closed channel stops the pump.
                    let Some(msg) = subscription_message(&id, &event) else {
                        break;
                    };
                    metrics::downstream_subscription_message(
                        DownstreamProtocol::WsJsonRpc,
                        ApiMethod::NativeSubscribe,
                        Some(&chain),
                    );
                    if logs::access_enabled() {
                        logs::access_log(&access::AccessRecord::new(
                            logs::Channel::WsJsonRpc,
                            access::Payload::NativeSubscribe(access::OnBlockchain::new(
                                Some(&chain),
                                access::NativeSubscribe {
                                    request: ctx.request_details(),
                                    payload_size_bytes: event.len() as u64,
                                    native_subscribe: access::NativeSubscribeItemDetails {
                                        method: topic.clone(),
                                        payload_size_bytes: event.len() as u64,
                                    },
                                    response_body: logs::include_messages()
                                        .then(|| String::from_utf8_lossy(&event).into_owned()),
                                },
                            )),
                        ));
                    }
                    if out.send(Message::text(msg)).await.is_err() {
                        break;
                    }
                }
            });
            subscriptions.insert(sub_id, handle.abort_handle());
        }
        Err(EgressError::UnsupportedMethod(method)) => {
            record(RequestStatus::Error);
            let _ = out_tx
                .send(Message::text(protocol::build_error(
                    &req.id,
                    CODE_METHOD_NOT_FOUND,
                    format!("Subscription type {method} is not supported"),
                    None,
                )))
                .await;
        }
    }
}

/// Cancel a subscription by id and report whether one was active.
async fn handle_unsubscribe(
    req: &ProxyRequest,
    out_tx: &mpsc::Sender<Message>,
    subscriptions: &mut HashMap<String, AbortHandle>,
) {
    let removed = req
        .params
        .as_array()
        .and_then(|a| a.first())
        .and_then(|v| v.as_str())
        .and_then(|id| subscriptions.remove(id));
    if let Some(handle) = &removed {
        handle.abort();
    }
    let _ = out_tx
        .send(Message::text(protocol::build_success_value(
            &req.id,
            serde_json::Value::Bool(removed.is_some()),
        )))
        .await;
}

/// Extract `(topic, params)` from a subscribe request's params array. Ports the
/// legacy `splitMethodParams`: one or two elements only.
fn subscribe_params(params: &serde_json::Value) -> Option<(String, Option<serde_json::Value>)> {
    let arr = params.as_array()?;
    match arr.len() {
        1 => Some((arr[0].as_str()?.to_string(), None)),
        2 => Some((arr[0].as_str()?.to_string(), Some(arr[1].clone()))),
        _ => None,
    }
}

/// Wrap a subscription event in the `eth_subscription` envelope. Returns `None`
/// if the event isn't valid JSON (it always is, coming from the Ethereum
/// egress — the only kind a proxy route carries).
fn subscription_message(sub_id: &str, event: &[u8]) -> Option<String> {
    // The event goes into the envelope as it is, without building a JSON tree
    // of it just to serialize it back.
    let result: &RawValue = serde_json::from_slice(event).ok()?;
    serde_json::to_string(&SubscriptionEnvelope {
        jsonrpc: "2.0",
        method: "eth_subscription",
        params: SubscriptionEvent {
            subscription: sub_id,
            result,
        },
    })
    .ok()
}

/// The `eth_subscription` notification sent to a subscriber.
#[derive(serde::Serialize)]
struct SubscriptionEnvelope<'a> {
    jsonrpc: &'static str,
    method: &'static str,
    params: SubscriptionEvent<'a>,
}

/// The subscription id goes before the result, unlike in the legacy version, so
/// a client reading the message as a stream knows which subscription it is, and
/// how to parse the result, before the result comes.
#[derive(serde::Serialize)]
struct SubscriptionEvent<'a> {
    subscription: &'a str,
    result: &'a RawValue,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_message_has_id_before_result() {
        let msg = subscription_message("0xa1", br#"{"number":"0x10"}"#).unwrap();

        assert_eq!(
            msg,
            r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0xa1","result":{"number":"0x10"}}}"#
        );
    }

    fn result_of(msg: &str) -> serde_json::Value {
        let value: serde_json::Value = serde_json::from_str(msg).unwrap();
        assert_eq!(value["method"], "eth_subscription");
        assert_eq!(value["params"]["subscription"], "0xa1");
        value["params"]["result"].clone()
    }

    #[test]
    fn subscription_message_passes_json_through() {
        let msg = subscription_message("0xa1", br#"{"number":"0x10"}"#).unwrap();
        assert_eq!(result_of(&msg), serde_json::json!({"number": "0x10"}));
    }

    #[test]
    fn subscription_message_drops_non_json_events() {
        assert_eq!(subscription_message("0xa1", &[0x00, 0xFF, 0x10]), None);
    }
}
