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

//! Maps a wire-reported MySQL column to the canonical [`MySqlType`] and
//! validates it against the frozen GreptimeDB type.

use common_relational::MySqlType;
use datatypes::prelude::ConcreteDataType;
use mysql_async::consts::{ColumnFlags, ColumnType};

use crate::error::{Result, decode_err};

/// Normalizes a wire-reported MySQL column into a [`MySqlType`].
///
/// The text/binary distinction for string columns is recovered from the
/// column's character set id (63 = binary), matching the `CHARACTER_SET_NAME`
/// the creation side reads from `INFORMATION_SCHEMA`.
pub(crate) fn from_column(column: &mysql_async::Column) -> Option<MySqlType> {
    let unsigned = column.flags().contains(ColumnFlags::UNSIGNED_FLAG);
    let binary = column.character_set() == 63;
    Some(match column.column_type() {
        ColumnType::MYSQL_TYPE_TINY => MySqlType::TinyInt { unsigned },
        ColumnType::MYSQL_TYPE_SHORT => MySqlType::SmallInt { unsigned },
        ColumnType::MYSQL_TYPE_INT24 => MySqlType::MediumInt { unsigned },
        ColumnType::MYSQL_TYPE_LONG => MySqlType::Int { unsigned },
        ColumnType::MYSQL_TYPE_LONGLONG => MySqlType::BigInt { unsigned },
        ColumnType::MYSQL_TYPE_YEAR => MySqlType::Year,
        ColumnType::MYSQL_TYPE_FLOAT => MySqlType::Float,
        ColumnType::MYSQL_TYPE_DOUBLE => MySqlType::Double,
        ColumnType::MYSQL_TYPE_DECIMAL | ColumnType::MYSQL_TYPE_NEWDECIMAL => MySqlType::Decimal {
            // The wire protocol does not report a `DECIMAL`'s precision
            // reliably, so leave it unknown; `matches` then falls back to a
            // scale-only comparison and the decoder enforces the frozen
            // precision.
            precision: None,
            scale: column.decimals() as i8,
        },
        ColumnType::MYSQL_TYPE_VARCHAR
        | ColumnType::MYSQL_TYPE_VAR_STRING
        | ColumnType::MYSQL_TYPE_STRING => {
            if binary {
                MySqlType::Binary
            } else {
                MySqlType::Text
            }
        }
        ColumnType::MYSQL_TYPE_ENUM | ColumnType::MYSQL_TYPE_SET => MySqlType::Text,
        ColumnType::MYSQL_TYPE_TINY_BLOB
        | ColumnType::MYSQL_TYPE_BLOB
        | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
        | ColumnType::MYSQL_TYPE_LONG_BLOB => {
            if binary {
                MySqlType::Binary
            } else {
                MySqlType::Text
            }
        }
        ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE => MySqlType::Date,
        ColumnType::MYSQL_TYPE_DATETIME
        | ColumnType::MYSQL_TYPE_DATETIME2
        | ColumnType::MYSQL_TYPE_TIMESTAMP
        | ColumnType::MYSQL_TYPE_TIMESTAMP2 => MySqlType::Timestamp {
            fsp: datetime_fsp(column),
        },
        ColumnType::MYSQL_TYPE_JSON => MySqlType::Json,
        _ => return None,
    })
}

/// Validates that a wire-reported column still matches the frozen GreptimeDB type.
pub(crate) fn validate_column(
    column: &mysql_async::Column,
    data_type: &ConcreteDataType,
    name: &str,
) -> Result<()> {
    if from_column(column).is_some_and(|ty| ty.matches(data_type)) {
        Ok(())
    } else {
        Err(decode_err(
            name,
            format!(
                "remote column type {:?} does not match the frozen type {data_type}",
                column.column_type()
            ),
        ))
    }
}

/// Resolves the fractional-seconds precision of a `DATETIME`/`TIMESTAMP` column.
///
/// The text protocol reports both `DATETIME` and `DATETIME2` (and `TIMESTAMP`
/// / `TIMESTAMP2`), but the fractional-seconds precision is always carried in
/// the `decimals` field regardless of the reported column type.
fn datetime_fsp(column: &mysql_async::Column) -> u8 {
    column.decimals()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datatypes::prelude::ConcreteDataType;
    use mysql_async::consts::{ColumnFlags, ColumnType};

    fn col(column_type: ColumnType) -> mysql_async::Column {
        mysql_async::Column::new(column_type)
    }

    #[test]
    fn test_from_column_integer_unsigned() {
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_TINY)),
            Some(MySqlType::TinyInt { unsigned: false })
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_TINY).with_flags(ColumnFlags::UNSIGNED_FLAG)),
            Some(MySqlType::TinyInt { unsigned: true })
        );
        assert_eq!(
            from_column(
                &col(ColumnType::MYSQL_TYPE_LONGLONG).with_flags(ColumnFlags::UNSIGNED_FLAG)
            ),
            Some(MySqlType::BigInt { unsigned: true })
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_INT24)),
            Some(MySqlType::MediumInt { unsigned: false })
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_YEAR)),
            Some(MySqlType::Year)
        );
    }

    #[test]
    fn test_from_column_string_binary_charset() {
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_VAR_STRING)),
            Some(MySqlType::Text)
        );
        // A `_bin` collation keeps a text charset, so BINARY_FLAG must not make it binary.
        assert_eq!(
            from_column(
                &col(ColumnType::MYSQL_TYPE_VAR_STRING)
                    .with_character_set(255)
                    .with_flags(ColumnFlags::BINARY_FLAG)
            ),
            Some(MySqlType::Text)
        );
        // Charset 63 (binary) maps to Binary.
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_VAR_STRING).with_character_set(63)),
            Some(MySqlType::Binary)
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_BLOB)),
            Some(MySqlType::Text)
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_BLOB).with_character_set(63)),
            Some(MySqlType::Binary)
        );
        // ENUM/SET are always text.
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_ENUM)),
            Some(MySqlType::Text)
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_SET)),
            Some(MySqlType::Text)
        );
    }

    #[test]
    fn test_from_column_decimal_scale() {
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_DECIMAL).with_decimals(2)),
            Some(MySqlType::Decimal {
                precision: None,
                scale: 2
            })
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_NEWDECIMAL).with_decimals(6)),
            Some(MySqlType::Decimal {
                precision: None,
                scale: 6
            })
        );
    }

    #[test]
    fn test_from_column_temporal() {
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_DATE)),
            Some(MySqlType::Date)
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_NEWDATE)),
            Some(MySqlType::Date)
        );
        // DATETIME/TIMESTAMP have fixed fsp 0.
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_DATETIME)),
            Some(MySqlType::Timestamp { fsp: 0 })
        );
        // DATETIME2/TIMESTAMP2 carry fsp in decimals.
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_DATETIME2).with_decimals(3)),
            Some(MySqlType::Timestamp { fsp: 3 })
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_TIMESTAMP2).with_decimals(6)),
            Some(MySqlType::Timestamp { fsp: 6 })
        );
        assert_eq!(
            from_column(&col(ColumnType::MYSQL_TYPE_JSON)),
            Some(MySqlType::Json)
        );
    }

    #[test]
    fn test_from_column_unsupported() {
        assert_eq!(from_column(&col(ColumnType::MYSQL_TYPE_BIT)), None);
        assert_eq!(from_column(&col(ColumnType::MYSQL_TYPE_TIME)), None);
        assert_eq!(from_column(&col(ColumnType::MYSQL_TYPE_GEOMETRY)), None);
    }

    #[test]
    fn test_validate_column_binary_drift() {
        // A VARBINARY frozen as Binary must not match a drifted VARCHAR (text).
        let binary_frozen = ConcreteDataType::binary_datatype();
        let varbinary = col(ColumnType::MYSQL_TYPE_VAR_STRING).with_character_set(63);
        assert!(validate_column(&varbinary, &binary_frozen, "c").is_ok());
        let varchar = col(ColumnType::MYSQL_TYPE_VAR_STRING);
        assert!(validate_column(&varchar, &binary_frozen, "c").is_err());
    }

    #[test]
    fn test_validate_column_timestamp_fsp_drift() {
        // A DATETIME(3) frozen as milliseconds must not match a drifted DATETIME(6):
        // the fsp is carried in the column's `decimals` field even when the text
        // protocol reports the column as MYSQL_TYPE_DATETIME.
        let ms_frozen = ConcreteDataType::timestamp_millisecond_datatype();
        let dt3 = col(ColumnType::MYSQL_TYPE_DATETIME2).with_decimals(3);
        assert!(validate_column(&dt3, &ms_frozen, "c").is_ok());
        let dt6 = col(ColumnType::MYSQL_TYPE_DATETIME2).with_decimals(6);
        assert!(validate_column(&dt6, &ms_frozen, "c").is_err());
        // DATETIME(6) reported as MYSQL_TYPE_DATETIME still carries fsp 6.
        let dt6_plain = col(ColumnType::MYSQL_TYPE_DATETIME).with_decimals(6);
        assert!(validate_column(&dt6_plain, &ms_frozen, "c").is_err());
    }
}
