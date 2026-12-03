// Copyright 2023 Greptime Team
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

use common_base::readable_size::ReadableSize;
use serde::{Deserialize, Deserializer, Serialize, de};
use servers::postgres::COPY_IN_MAX_PAYLOAD_BYTES;
use servers::tls::TlsOption;

fn default_max_copy_in_payload() -> ReadableSize {
    ReadableSize(COPY_IN_MAX_PAYLOAD_BYTES)
}

fn deserialize_max_copy_in_payload<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<ReadableSize, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Size {
        Bytes(u64),
        Text(String),
    }

    match Size::deserialize(deserializer)? {
        Size::Bytes(bytes) => Ok(ReadableSize(bytes)),
        Size::Text(text) => {
            let size: ReadableSize = text.parse().map_err(de::Error::custom)?;
            // ReadableSize truncates to bytes. Only an explicit zero may turn
            // off this cap; inspect the significand even if f64 underflowed.
            if size.as_bytes() == 0
                && (text.trim_start().starts_with('-')
                    || text
                        .bytes()
                        .take_while(|&b| !matches!(b, b'e' | b'E'))
                        .any(|b| matches!(b, b'1'..=b'9')))
            {
                return Err(de::Error::custom(
                    "max_copy_in_payload must be zero (unlimited) or at least one byte",
                ));
            }
            Ok(size)
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PostgresOptions {
    pub enable: bool,
    pub addr: String,
    pub runtime_size: usize,
    #[serde(default = "Default::default")]
    pub tls: TlsOption,
    /// Server-side keep-alive time.
    ///
    /// Set to 0 (default) to disable.
    #[serde(default = "Default::default")]
    #[serde(with = "humantime_serde")]
    pub keep_alive: std::time::Duration,
    /// Maximum size of a table-less `COPY ... FROM STDIN` payload: the
    /// influxdb line protocol, OTLP and Prometheus Remote Write formats,
    /// which buffer the whole payload until the copy completes, like an
    /// HTTP request body. Table-bound formats (csv, jsonl, arrow) stream
    /// and are not bound by it.
    /// The following units are supported: `B`, `KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`, `TB`, `TiB`, `PB`, `PiB`.
    /// Set to 0 to disable the limit; nonzero sizes must be at least one byte.
    #[serde(
        default = "default_max_copy_in_payload",
        deserialize_with = "deserialize_max_copy_in_payload"
    )]
    pub max_copy_in_payload: ReadableSize,
}

impl Default for PostgresOptions {
    fn default() -> Self {
        Self {
            enable: true,
            addr: "127.0.0.1:4003".to_string(),
            runtime_size: 2,
            tls: Default::default(),
            keep_alive: std::time::Duration::from_secs(0),
            max_copy_in_payload: default_max_copy_in_payload(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_max_copy_in_payload() {
        let parse = |value: &str| {
            toml::from_str::<PostgresOptions>(&format!(
                "enable = true\naddr = '127.0.0.1:4003'\nruntime_size = 2\nmax_copy_in_payload = {value}"
            ))
        };
        for value in ["-1", "'-1MiB'", "'0.5B'", "'1e-999B'"] {
            assert!(parse(value).is_err(), "{value} must not disable the cap");
        }
        for (value, bytes) in [
            ("0", 0),
            ("'0KiB'", 0),
            ("'0e2B'", 0),
            ("1", 1),
            ("'0.5KiB'", 512),
        ] {
            let opts = parse(value).unwrap();
            assert_eq!(opts.max_copy_in_payload.as_bytes(), bytes);
            assert_eq!(
                toml::from_str::<PostgresOptions>(&toml::to_string(&opts).unwrap()).unwrap(),
                opts
            );
        }
    }
}
