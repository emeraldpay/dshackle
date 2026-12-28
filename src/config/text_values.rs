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

//! Reads numbers and booleans that come as text.
//!
//! The value of an environment variable is always text, so after the
//! substitution `port: ${REDIS_PORT}` is a string, which `serde_yaml` refuses
//! for a number. What the text means is known only by the field that reads it:
//! `12345` is a number for a port, but has to stay a string for a password. So
//! it's converted here, when a field asks for a particular type, and not at
//! the time of the substitution.

use serde::de::value::{MapDeserializer, SeqDeserializer};
use serde::de::{DeserializeOwned, Error as _, IntoDeserializer, Unexpected, Visitor};
use serde::{Deserialize, Deserializer};
use serde_yaml::{Error, Mapping, Value};

/// Same as [`serde_yaml::from_value`], but accepts text where a number or a
/// boolean is expected.
pub fn from_value<T: DeserializeOwned>(value: Value) -> Result<T, Error> {
    T::deserialize(TextValue(value))
}

/// To use with `#[serde(flatten)]`. Serde copies the values of a flattened
/// struct to its own buffer, and reads them from there with its own strict
/// rules, bypassing [`from_value`].
pub fn deserialize_flattened<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    let fields = Mapping::deserialize(deserializer)?;
    from_value(Value::Mapping(fields)).map_err(D::Error::custom)
}

/// Wraps each value of the YAML tree, to know which type the field asks for.
struct TextValue(Value);

impl IntoDeserializer<'_, Error> for TextValue {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

/// Collections have to be unwrapped here for their elements to be wrapped too.
/// Anything else is read as `serde_yaml` does it.
macro_rules! deserialize_nested {
    ($($method:ident($($arg:ident: $type:ty),*))*) => {$(
        fn $method<V: Visitor<'de>>(self, $($arg: $type,)* visitor: V) -> Result<V::Value, Error> {
            match self.0 {
                Value::Mapping(fields) => {
                    let mut fields =
                        MapDeserializer::new(fields.into_iter().map(|(k, v)| (k, TextValue(v))));
                    let result = visitor.visit_map(&mut fields)?;
                    fields.end()?;
                    Ok(result)
                }
                Value::Sequence(items) => {
                    let mut items = SeqDeserializer::new(items.into_iter().map(TextValue));
                    let result = visitor.visit_seq(&mut items)?;
                    items.end()?;
                    Ok(result)
                }
                other => other.$method($($arg,)* visitor),
            }
        }
    )*};
}

macro_rules! deserialize_integer {
    ($($method:ident)*) => {$(
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            let Value::String(text) = self.0 else {
                return self.0.$method(visitor);
            };
            // Read as the widest type, the visitor checks the actual range
            if let Ok(number) = text.trim().parse::<u64>() {
                visitor.visit_u64(number)
            } else if let Ok(number) = text.trim().parse::<i64>() {
                visitor.visit_i64(number)
            } else {
                Err(Error::invalid_value(Unexpected::Str(&text), &visitor))
            }
        }
    )*};
}

macro_rules! deserialize_as_is {
    ($($method:ident($($arg:ident: $type:ty),*))*) => {$(
        fn $method<V: Visitor<'de>>(self, $($arg: $type,)* visitor: V) -> Result<V::Value, Error> {
            self.0.$method($($arg,)* visitor)
        }
    )*};
}

impl<'de> Deserializer<'de> for TextValue {
    type Error = Error;

    deserialize_nested! {
        deserialize_any()
        deserialize_map()
        deserialize_seq()
        deserialize_tuple(len: usize)
        deserialize_tuple_struct(name: &'static str, len: usize)
        deserialize_struct(name: &'static str, fields: &'static [&'static str])
    }

    deserialize_integer! {
        deserialize_u8 deserialize_u16 deserialize_u32 deserialize_u64
        deserialize_i8 deserialize_i16 deserialize_i32 deserialize_i64
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let Value::String(text) = self.0 else {
            return self.0.deserialize_bool(visitor);
        };
        match text.trim().to_ascii_lowercase().as_str() {
            "true" => visitor.visit_bool(true),
            "false" => visitor.visit_bool(false),
            _ => Err(Error::invalid_value(Unexpected::Str(&text), &visitor)),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.0 {
            Value::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    deserialize_as_is! {
        deserialize_f32()
        deserialize_f64()
        deserialize_char()
        deserialize_str()
        deserialize_string()
        deserialize_bytes()
        deserialize_byte_buf()
        deserialize_unit()
        deserialize_unit_struct(name: &'static str)
        deserialize_enum(name: &'static str, variants: &'static [&'static str])
        deserialize_identifier()
        deserialize_ignored_any()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::cache::RedisConfig;
    use crate::config::log::AccessLogConfig;
    use crate::config::upstreams::RawUpstream;

    fn read<T: DeserializeOwned>(yaml: &str) -> Result<T, Error> {
        from_value(serde_yaml::from_str(yaml).unwrap())
    }

    #[test]
    fn reads_number_and_boolean_from_text() {
        let redis: RedisConfig = read(r#"{enabled: "False", port: "16379", db: " 2 "}"#).unwrap();

        assert!(!redis.enabled);
        assert_eq!(redis.port, 16379);
        assert_eq!(redis.db, 2);
    }

    #[test]
    fn reads_plain_values() {
        let redis: RedisConfig = read("{enabled: false, port: 16379}").unwrap();

        assert!(!redis.enabled);
        assert_eq!(redis.port, 16379);
    }

    #[test]
    fn keeps_text_for_text_field() {
        let redis: RedisConfig = read(r#"{password: "0012345"}"#).unwrap();

        assert_eq!(redis.password.as_deref(), Some("0012345"));
    }

    #[test]
    fn reads_nested_and_optional_values() {
        let upstream: RawUpstream = read(
            r#"
            id: test
            options: {min-peers: "5", priority: "-1", disable-validation: "true"}
            limits: [{period: minute, requests: "10"}]
            labels: {archive: true, version: "12"}
            connection: {ethereum: {ws: {url: "ws://localhost", frame-size: "5mb", connections: "3"}}}
            "#,
        )
        .unwrap();

        let options = upstream.options.unwrap();
        assert_eq!(options.min_peers, Some(5));
        assert_eq!(options.priority, Some(-1));
        assert_eq!(options.disable_validation, Some(true));
        assert_eq!(upstream.limits[0].requests.get(), 10);
        assert_eq!(upstream.labels["archive"], "true");
        assert_eq!(upstream.labels["version"], "12");
        let ws = upstream.connection.unwrap().ethereum.unwrap().ws.unwrap();
        assert_eq!(ws.frame_size, Some(5 * 1024 * 1024));
        assert_eq!(ws.connections, Some(3));
    }

    #[test]
    fn reads_flattened_values() {
        let log: AccessLogConfig =
            read(r#"{enabled: "true", type: socket, host: localhost, port: "9000", buffer: "50"}"#)
                .unwrap();

        assert!(log.enabled);
        assert_eq!(log.target.host.as_deref(), Some("localhost"));
        assert_eq!(log.target.port, Some(9000));
        assert_eq!(log.target.buffer, Some(50));
    }

    #[test]
    fn refuses_text_of_another_type() {
        // An empty one is what a variable that isn't set gives
        for port in ["", "redis", "70000", "-1", "1.5"] {
            let result = read::<RedisConfig>(&format!("{{port: \"{port}\"}}"));
            assert!(result.is_err(), "accepted as a port: '{port}'");
        }
        assert!(read::<RedisConfig>(r#"{enabled: ""}"#).is_err());
        assert!(read::<RedisConfig>(r#"{enabled: "1"}"#).is_err());
    }
}
