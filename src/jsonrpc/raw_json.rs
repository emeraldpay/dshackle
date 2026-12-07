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

//! A JSON value kept as the bytes it came in.

use bytes::Bytes;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// A valid JSON value kept as raw bytes, like [`RawValue`], but as a part of a
/// shared buffer.
///
/// An upstream response may be hundreds of megabytes (e.g., traces), and its
/// `result` is almost all of it. A `Box<RawValue>` would be another copy of it
/// next to the response body, while this one is a slice of that body. For the
/// same reason it goes to a client as it is, see [`into_bytes`](Self::into_bytes).
///
/// Do not keep it for long (a cache, a head): it holds the whole buffer it's
/// a part of. Copy the bytes instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawJson(Bytes);

impl RawJson {
    /// Take the JSON value contained in the bytes, without copying it. The
    /// whitespace around the value is left out.
    pub fn from_bytes(json: Bytes) -> Result<Self, serde_json::Error> {
        let raw: &RawValue = serde_json::from_slice(&json)?;
        Ok(Self::slice_of(&json, raw))
    }

    /// Same as [`from_bytes`](Self::from_bytes), reusing the buffer of the vector.
    pub fn from_vec(json: Vec<u8>) -> Result<Self, serde_json::Error> {
        Self::from_bytes(Bytes::from(json))
    }

    /// A value parsed out of the `buffer`, as a slice of it.
    ///
    /// # Panics
    ///
    /// If `raw` is not a part of the `buffer`.
    pub fn slice_of(buffer: &Bytes, raw: &RawValue) -> Self {
        Self(buffer.slice_ref(raw.get().as_bytes()))
    }

    /// The JSON text.
    pub fn get(&self) -> &str {
        // SAFETY: every constructor takes the bytes from a `RawValue`, which is
        // a `str`. Validating it here would scan the whole value on each call.
        unsafe { std::str::from_utf8_unchecked(&self.0) }
    }

    /// The JSON text as bytes, still sharing the buffer.
    pub fn into_bytes(self) -> Bytes {
        self.0
    }

    /// The JSON text as an owned vector. It reuses the buffer when nothing else
    /// shares it, which is the usual case for a response that came for a single
    /// call; otherwise it's a copy.
    pub fn into_vec(self) -> Vec<u8> {
        Vec::from(self.0)
    }
}

impl From<Box<RawValue>> for RawJson {
    fn from(raw: Box<RawValue>) -> Self {
        Self(Bytes::from(String::from(Box::<str>::from(raw))))
    }
}

/// Deserializes into a buffer of its own, i.e., it's a copy of the value from
/// the input. To share the buffer of a response, use `JsonRpcResponse::parse`.
impl<'de> Deserialize<'de> for RawJson {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Box::<RawValue>::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_value_without_surrounding_whitespace() {
        let json = RawJson::from_vec("  {\"a\": 1} \n".into()).unwrap();

        assert_eq!(json.get(), "{\"a\": 1}");
    }

    #[test]
    fn rejects_invalid_json() {
        assert!(RawJson::from_vec("{\"a\":".into()).is_err());
        assert!(RawJson::from_vec("1 2".into()).is_err());
    }

    #[test]
    fn rejects_invalid_utf8() {
        assert!(RawJson::from_vec(vec![b'"', 0xff, b'"']).is_err());
    }

    #[test]
    fn shares_the_buffer_it_came_in() {
        let buffer = Bytes::from("[1,2,3]".to_string());
        let start = buffer.as_ptr();

        let json = RawJson::from_bytes(buffer).unwrap();

        assert_eq!(json.into_bytes().as_ptr(), start);
    }

    #[test]
    fn gives_vector_without_copy_when_not_shared() {
        let buffer = b"[1,2,3]".to_vec();
        let start = buffer.as_ptr();

        let vec = RawJson::from_vec(buffer).unwrap().into_vec();

        assert_eq!(vec, b"[1,2,3]");
        assert_eq!(vec.as_ptr(), start);
    }

    #[test]
    fn keeps_boxed_raw_value() {
        let raw = RawValue::from_string("\"0x1\"".to_string()).unwrap();

        assert_eq!(RawJson::from(raw).get(), "\"0x1\"");
    }
}
