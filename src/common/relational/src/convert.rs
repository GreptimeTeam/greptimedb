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

//! A canonical MySQL column type, shared by table creation and scan validation.
//!
//! MySQL describes a column in two different representations depending on
//! where you look: `INFORMATION_SCHEMA.COLUMNS` reports a `DATA_TYPE` string
//! plus precision/scale/fsp, while the wire protocol reports a `ColumnType`
//! enum plus column flags. [`MySqlType`] is the single intermediate form both
//! sides normalize into, so the mapping to a GreptimeDB [`ConcreteDataType`]
//! is written exactly once.

use datatypes::prelude::ConcreteDataType;

/// A canonical MySQL column type with the attributes that affect its
/// GreptimeDB mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MySqlType {
    TinyInt {
        unsigned: bool,
    },
    SmallInt {
        unsigned: bool,
    },
    /// `MEDIUMINT` (reported as `INT24` on the wire).
    MediumInt {
        unsigned: bool,
    },
    Int {
        unsigned: bool,
    },
    BigInt {
        unsigned: bool,
    },
    Year,
    Float,
    Double,
    /// `DECIMAL` / `NUMERIC`.
    ///
    /// `precision` is `None` on the scan side, where the wire protocol does not
    /// report a `DECIMAL`'s precision reliably; [`MySqlType::matches`] then
    /// falls back to a scale-only comparison.
    Decimal {
        precision: Option<u8>,
        scale: i8,
    },
    /// A character string: `CHAR`/`VARCHAR`/`*TEXT` with a non-binary charset.
    Text,
    /// A binary string: `BINARY`/`VARBINARY`/`*BLOB`, or a text type declared
    /// with the `BINARY` attribute (charset `binary`).
    Binary,
    Date,
    /// `DATETIME` / `TIMESTAMP`; `fsp` is the fractional-seconds precision.
    Timestamp {
        fsp: u8,
    },
    Json,
}

impl MySqlType {
    /// Maps this MySQL type to its GreptimeDB [`ConcreteDataType`].
    ///
    /// Returns `None` for a MySQL type that cannot be represented (for example
    /// a `DECIMAL` wider than 38 digits, or a `TIMESTAMP` with an illegal
    /// fractional-seconds precision). The creation path treats `None` as an
    /// unsupported type.
    ///
    /// `Decimal { precision: None, .. }` never reaches this method: it is
    /// produced only by the scan-side adapter, which uses [`MySqlType::matches`].
    pub fn to_greptime_type(&self) -> Option<ConcreteDataType> {
        Some(match *self {
            MySqlType::TinyInt { unsigned: false } => ConcreteDataType::int8_datatype(),
            MySqlType::TinyInt { unsigned: true } => ConcreteDataType::uint8_datatype(),
            MySqlType::SmallInt { unsigned: false } => ConcreteDataType::int16_datatype(),
            MySqlType::SmallInt { unsigned: true } => ConcreteDataType::uint16_datatype(),
            MySqlType::MediumInt { unsigned: false } | MySqlType::Int { unsigned: false } => {
                ConcreteDataType::int32_datatype()
            }
            MySqlType::MediumInt { unsigned: true } | MySqlType::Int { unsigned: true } => {
                ConcreteDataType::uint32_datatype()
            }
            MySqlType::BigInt { unsigned: false } => ConcreteDataType::int64_datatype(),
            MySqlType::BigInt { unsigned: true } => ConcreteDataType::uint64_datatype(),
            MySqlType::Year => ConcreteDataType::int16_datatype(),
            MySqlType::Float => ConcreteDataType::float32_datatype(),
            MySqlType::Double => ConcreteDataType::float64_datatype(),
            MySqlType::Decimal {
                precision: Some(p),
                scale,
            } => {
                // Defensive re-check; the adapters already validate before
                // narrowing, but keep the invariant here so an invalid value
                // is rejected rather than panicking `decimal128_datatype`.
                if !(1..=38).contains(&p) || scale < 0 || scale as u8 > p {
                    return None;
                }
                ConcreteDataType::decimal128_datatype(p, scale)
            }
            MySqlType::Decimal {
                precision: None, ..
            } => return None,
            MySqlType::Text => ConcreteDataType::string_datatype(),
            MySqlType::Binary => ConcreteDataType::binary_datatype(),
            MySqlType::Date => ConcreteDataType::date_datatype(),
            MySqlType::Timestamp { fsp } => match fsp {
                0 => ConcreteDataType::timestamp_second_datatype(),
                1..=3 => ConcreteDataType::timestamp_millisecond_datatype(),
                4..=6 => ConcreteDataType::timestamp_microsecond_datatype(),
                // An FSP above 6 is illegal; reject rather than guessing.
                _ => return None,
            },
            MySqlType::Json => ConcreteDataType::json_datatype(),
        })
    }

    /// Returns whether this MySQL type is compatible with a frozen GreptimeDB
    /// [`ConcreteDataType`].
    ///
    /// The scan side uses this: given the live wire-reported type and the type
    /// frozen at `CREATE EXTERNAL TABLE` time, decide whether they still agree.
    pub fn matches(&self, frozen: &ConcreteDataType) -> bool {
        match self {
            // The wire protocol does not report a `DECIMAL`'s precision
            // reliably, so when it is unknown, fall back to a scale-only
            // comparison; the frozen precision is still enforced by the
            // decoder. When it is known, compare both.
            MySqlType::Decimal {
                precision: Some(p),
                scale,
            } => matches!(frozen, ConcreteDataType::Decimal128(dt)
                if dt.precision() == *p && dt.scale() == *scale),
            MySqlType::Decimal {
                precision: None,
                scale,
            } => matches!(frozen, ConcreteDataType::Decimal128(dt) if dt.scale() == *scale),
            other => other.to_greptime_type().as_ref() == Some(frozen),
        }
    }
}

/// Normalizes an `INFORMATION_SCHEMA.COLUMNS` row into a [`MySqlType`].
///
/// `character_set_name` distinguishes a binary string from a text string: a
/// column is binary exactly when its charset is `binary`, regardless of
/// whether its collation ends in `_bin` (a `VARCHAR ... COLLATE utf8mb4_bin`
/// is still a text column).
#[allow(clippy::too_many_arguments)]
pub fn from_mysql_type_name(
    data_type: &str,
    unsigned: bool,
    precision: Option<u64>,
    scale: Option<i64>,
    fsp: Option<u8>,
    character_set_name: &str,
) -> Option<MySqlType> {
    let binary_charset = character_set_name.eq_ignore_ascii_case("binary");
    Some(match data_type {
        "tinyint" => MySqlType::TinyInt { unsigned },
        "smallint" => MySqlType::SmallInt { unsigned },
        "mediumint" => MySqlType::MediumInt { unsigned },
        "int" | "integer" => MySqlType::Int { unsigned },
        "bigint" => MySqlType::BigInt { unsigned },
        "float" => MySqlType::Float,
        "double" | "real" => MySqlType::Double,
        "decimal" | "numeric" => {
            let precision = precision.unwrap_or(10);
            let scale = scale.unwrap_or(0);
            // Validate on the wide types before narrowing, so an out-of-range
            // value is rejected rather than silently truncated by `as u8`/`as i8`.
            if !(1..=38).contains(&precision) {
                return None;
            }
            if scale < 0 || scale > precision as i64 {
                return None;
            }
            MySqlType::Decimal {
                precision: Some(precision as u8),
                scale: scale as i8,
            }
        }
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
            if binary_charset {
                MySqlType::Binary
            } else {
                MySqlType::Text
            }
        }
        // `ENUM`/`SET` are intentionally unsupported: a binary-charset ENUM is
        // reported as `MYSQL_TYPE_STRING` (charset 63) on the wire, which would
        // diverge from the `Text` frozen here, so they are rejected at creation.
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            MySqlType::Binary
        }
        "date" => MySqlType::Date,
        "datetime" | "timestamp" => MySqlType::Timestamp {
            fsp: fsp.unwrap_or(0),
        },
        "year" => MySqlType::Year,
        "json" => MySqlType::Json,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datatypes::prelude::ConcreteDataType;

    fn ty(
        data_type: &str,
        unsigned: bool,
        precision: Option<u64>,
        scale: Option<i64>,
        fsp: Option<u8>,
        charset: &str,
    ) -> Option<MySqlType> {
        from_mysql_type_name(data_type, unsigned, precision, scale, fsp, charset)
    }

    #[test]
    fn test_integer_types() {
        assert_eq!(
            ty("tinyint", false, None, None, None, "utf8mb4"),
            Some(MySqlType::TinyInt { unsigned: false })
        );
        assert_eq!(
            ty("tinyint", true, None, None, None, "utf8mb4"),
            Some(MySqlType::TinyInt { unsigned: true })
        );
        assert_eq!(
            ty("smallint", false, None, None, None, "utf8mb4"),
            Some(MySqlType::SmallInt { unsigned: false })
        );
        assert_eq!(
            ty("mediumint", false, None, None, None, "utf8mb4"),
            Some(MySqlType::MediumInt { unsigned: false })
        );
        assert_eq!(
            ty("int", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Int { unsigned: false })
        );
        assert_eq!(
            ty("integer", true, None, None, None, "utf8mb4"),
            Some(MySqlType::Int { unsigned: true })
        );
        assert_eq!(
            ty("bigint", true, None, None, None, "utf8mb4"),
            Some(MySqlType::BigInt { unsigned: true })
        );
        assert_eq!(
            ty("year", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Year)
        );
    }

    #[test]
    fn test_to_greptime_integer() {
        assert_eq!(
            MySqlType::TinyInt { unsigned: false }.to_greptime_type(),
            Some(ConcreteDataType::int8_datatype())
        );
        assert_eq!(
            MySqlType::TinyInt { unsigned: true }.to_greptime_type(),
            Some(ConcreteDataType::uint8_datatype())
        );
        assert_eq!(
            MySqlType::Int { unsigned: false }.to_greptime_type(),
            Some(ConcreteDataType::int32_datatype())
        );
        assert_eq!(
            MySqlType::MediumInt { unsigned: false }.to_greptime_type(),
            Some(ConcreteDataType::int32_datatype())
        );
        assert_eq!(
            MySqlType::BigInt { unsigned: true }.to_greptime_type(),
            Some(ConcreteDataType::uint64_datatype())
        );
        assert_eq!(
            MySqlType::Year.to_greptime_type(),
            Some(ConcreteDataType::int16_datatype())
        );
    }

    #[test]
    fn test_float_double_real() {
        assert_eq!(
            ty("float", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Float)
        );
        assert_eq!(
            ty("double", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Double)
        );
        assert_eq!(
            ty("real", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Double)
        );
        assert_eq!(
            MySqlType::Float.to_greptime_type(),
            Some(ConcreteDataType::float32_datatype())
        );
        assert_eq!(
            MySqlType::Double.to_greptime_type(),
            Some(ConcreteDataType::float64_datatype())
        );
    }

    #[test]
    fn test_decimal() {
        assert_eq!(
            ty("decimal", false, Some(12), Some(2), None, "utf8mb4"),
            Some(MySqlType::Decimal {
                precision: Some(12),
                scale: 2
            })
        );
        // Defaults to (10, 0).
        assert_eq!(
            ty("decimal", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Decimal {
                precision: Some(10),
                scale: 0
            })
        );
        // `numeric` is a synonym.
        assert_eq!(
            ty("numeric", false, Some(18), Some(6), None, "utf8mb4"),
            Some(MySqlType::Decimal {
                precision: Some(18),
                scale: 6
            })
        );
        // precision > 38 is rejected.
        assert_eq!(
            ty("decimal", false, Some(65), Some(30), None, "utf8mb4"),
            None
        );
        // A precision of 260 must not truncate to 4 and sneak through.
        assert_eq!(
            ty("decimal", false, Some(260), Some(0), None, "utf8mb4"),
            None
        );
        // scale out of range is rejected.
        assert_eq!(
            ty("decimal", false, Some(10), Some(11), None, "utf8mb4"),
            None
        );
        assert_eq!(
            ty("decimal", false, Some(10), Some(-1), None, "utf8mb4"),
            None
        );

        assert_eq!(
            MySqlType::Decimal {
                precision: Some(12),
                scale: 2
            }
            .to_greptime_type(),
            Some(ConcreteDataType::decimal128_datatype(12, 2))
        );
        assert_eq!(
            MySqlType::Decimal {
                precision: Some(39),
                scale: 0
            }
            .to_greptime_type(),
            None
        );
        assert_eq!(
            MySqlType::Decimal {
                precision: Some(0),
                scale: 0
            }
            .to_greptime_type(),
            None
        );
    }

    #[test]
    fn test_string_vs_binary_by_charset() {
        // Text strings.
        assert_eq!(
            ty("varchar", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Text)
        );
        assert_eq!(
            ty("text", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Text)
        );
        assert_eq!(ty("enum", false, None, None, None, "utf8mb4"), None);
        assert_eq!(ty("set", false, None, None, None, "utf8mb4"), None);
        // A `_bin` collation is still a text column: its charset stays utf8mb4.
        assert_eq!(
            ty("varchar", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Text)
        );
        // Binary strings.
        assert_eq!(
            ty("varbinary", false, None, None, None, "binary"),
            Some(MySqlType::Binary)
        );
        assert_eq!(
            ty("blob", false, None, None, None, "binary"),
            Some(MySqlType::Binary)
        );
        // The `BINARY` attribute / `CHARACTER SET binary` turns a text type binary.
        assert_eq!(
            ty("varchar", false, None, None, None, "binary"),
            Some(MySqlType::Binary)
        );
        assert_eq!(
            ty("char", false, None, None, None, "binary"),
            Some(MySqlType::Binary)
        );

        assert_eq!(
            MySqlType::Text.to_greptime_type(),
            Some(ConcreteDataType::string_datatype())
        );
        assert_eq!(
            MySqlType::Binary.to_greptime_type(),
            Some(ConcreteDataType::binary_datatype())
        );
    }

    #[test]
    fn test_temporal() {
        assert_eq!(
            ty("date", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Date)
        );
        assert_eq!(
            ty("datetime", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Timestamp { fsp: 0 })
        );
        assert_eq!(
            ty("datetime", false, None, None, Some(3), "utf8mb4"),
            Some(MySqlType::Timestamp { fsp: 3 })
        );
        assert_eq!(
            ty("timestamp", false, None, None, Some(6), "utf8mb4"),
            Some(MySqlType::Timestamp { fsp: 6 })
        );

        assert_eq!(
            MySqlType::Timestamp { fsp: 0 }.to_greptime_type(),
            Some(ConcreteDataType::timestamp_second_datatype())
        );
        assert_eq!(
            MySqlType::Timestamp { fsp: 3 }.to_greptime_type(),
            Some(ConcreteDataType::timestamp_millisecond_datatype())
        );
        assert_eq!(
            MySqlType::Timestamp { fsp: 6 }.to_greptime_type(),
            Some(ConcreteDataType::timestamp_microsecond_datatype())
        );
        // fsp >= 7 is illegal and must be rejected, not mapped to microseconds.
        assert_eq!(MySqlType::Timestamp { fsp: 7 }.to_greptime_type(), None);
    }

    #[test]
    fn test_json_and_unsupported() {
        assert_eq!(
            ty("json", false, None, None, None, "utf8mb4"),
            Some(MySqlType::Json)
        );
        assert_eq!(
            MySqlType::Json.to_greptime_type(),
            Some(ConcreteDataType::json_datatype())
        );
        assert_eq!(ty("bit", false, None, None, None, "utf8mb4"), None);
        assert_eq!(ty("time", false, None, None, None, "utf8mb4"), None);
        assert_eq!(ty("geometry", false, None, None, None, "utf8mb4"), None);
    }

    #[test]
    fn test_matches_decimal() {
        let frozen = ConcreteDataType::decimal128_datatype(12, 2);
        // Precision known: full comparison.
        assert!(
            MySqlType::Decimal {
                precision: Some(12),
                scale: 2
            }
            .matches(&frozen)
        );
        assert!(
            !MySqlType::Decimal {
                precision: Some(10),
                scale: 2
            }
            .matches(&frozen)
        );
        assert!(
            !MySqlType::Decimal {
                precision: Some(12),
                scale: 4
            }
            .matches(&frozen)
        );

        // Precision unknown: scale-only comparison.
        assert!(
            MySqlType::Decimal {
                precision: None,
                scale: 2
            }
            .matches(&frozen)
        );
        assert!(
            !MySqlType::Decimal {
                precision: None,
                scale: 4
            }
            .matches(&frozen)
        );
    }

    #[test]
    fn test_matches_timestamp_fsp_drift() {
        // A DATETIME(3) frozen as milliseconds must not match a drifted DATETIME(6).
        let frozen_ms = ConcreteDataType::timestamp_millisecond_datatype();
        assert!(MySqlType::Timestamp { fsp: 3 }.matches(&frozen_ms));
        assert!(!MySqlType::Timestamp { fsp: 6 }.matches(&frozen_ms));
        assert!(!MySqlType::Timestamp { fsp: 0 }.matches(&frozen_ms));
        assert!(!MySqlType::Text.matches(&frozen_ms));
    }
}
