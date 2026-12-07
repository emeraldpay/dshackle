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

//! Reading a JSON-RPC response from an upstream HTTP connection.

use crate::jsonrpc::JsonRpcResponse;
use crate::upstream::traits::UpstreamError;
use bytes::Bytes;

/// Read the whole body and parse it as a JSON-RPC response.
///
/// A response may be hundreds of megabytes (e.g., traces), so it's read into
/// a single buffer, which the result of the response then shares. Unlike
/// `Response::bytes`, which keeps all the received frames and then copies them
/// into one buffer, i.e., it holds the body twice.
pub async fn read_response(mut resp: reqwest::Response) -> Result<JsonRpcResponse, UpstreamError> {
    // It's unknown for a compressed or a chunked response, and then the buffer
    // grows as the data comes.
    let expected = resp
        .content_length()
        .and_then(|len| usize::try_from(len).ok())
        .unwrap_or(0);
    let mut body: Vec<u8> = Vec::new();
    // The size comes from the upstream, so it may be more than there is memory
    // for, which must fail the call and not the process.
    reserve(&mut body, expected)?;
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| UpstreamError::Transport(e.to_string()))?
    {
        if body.capacity() - body.len() < chunk.len() {
            // Doubles the buffer, as a plain `extend` does, but checking that the
            // memory is there.
            let additional = chunk.len().max(body.len());
            reserve(&mut body, additional)?;
        }
        body.extend_from_slice(&chunk);
    }
    JsonRpcResponse::parse(Bytes::from(body))
        .map_err(|e| UpstreamError::InvalidResponse(e.to_string()))
}

/// Make room for `additional` bytes, or fail the call when there is no memory
/// for that.
fn reserve(body: &mut Vec<u8>, additional: usize) -> Result<(), UpstreamError> {
    body.try_reserve_exact(additional).map_err(|_| {
        UpstreamError::InvalidResponse(format!(
            "not enough memory for a response of {} bytes",
            body.len() + additional
        ))
    })
}
