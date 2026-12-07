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

//! A serialized JSON-RPC response on its way to a client.

use bytes::Bytes;

/// One JSON-RPC response object, serialized, as the parts that make it when
/// put together.
///
/// It's in parts, so a result received from an upstream is sent to the client
/// from the same buffer it was read into. Joining it with the rest of the
/// response would copy it, and it may be hundreds of megabytes.
#[derive(Debug)]
pub struct ReplyJson(Vec<Bytes>);

impl ReplyJson {
    /// A response made of the given parts, which are valid JSON only together.
    pub fn from_parts(parts: Vec<Bytes>) -> Self {
        Self(parts)
    }

    /// Total size of the response, in bytes.
    pub fn len(&self) -> usize {
        self.0.iter().map(Bytes::len).sum()
    }

    /// The parts to send one after another.
    pub fn into_parts(self) -> Vec<Bytes> {
        self.0
    }

    /// The response as one string, for a transport that needs it whole (a
    /// WebSocket message). It's a copy, unless it's a single part.
    pub fn into_text(mut self) -> String {
        let joined = if self.0.len() == 1 {
            Vec::from(self.0.remove(0))
        } else {
            self.0.concat()
        };
        String::from_utf8(joined).expect("a response is made of JSON parts")
    }
}

impl From<String> for ReplyJson {
    fn from(json: String) -> Self {
        Self(vec![Bytes::from(json)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_parts() {
        let reply = ReplyJson::from_parts(vec![
            Bytes::from_static(b"{\"result\":"),
            Bytes::from_static(b"1"),
            Bytes::from_static(b"}"),
        ]);

        assert_eq!(reply.len(), 12);
        assert_eq!(reply.into_text(), "{\"result\":1}");
    }
}
