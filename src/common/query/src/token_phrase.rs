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

//! Arguments of phrase functions that both their evaluation and the index
//! read.

use datafusion_common::ScalarValue;
use datafusion_common::arrow::datatypes::DataType;

/// Returns the slop a literal `slop` argument asks for, larger ones clamped to
/// `u32::MAX`, `Ok(None)` for NULL, or the reason it is invalid. The index
/// prunes by the same rule.
pub fn phrase_slop(slop: &ScalarValue) -> Result<Option<u32>, String> {
    if slop.is_null() {
        return Ok(None);
    }
    if !slop.data_type().is_integer() {
        return Err(format!("slop must be an integer, got {slop}"));
    }
    let slop = match slop {
        ScalarValue::UInt64(Some(slop)) => *slop,
        _ => match slop.cast_to(&DataType::Int64) {
            Ok(ScalarValue::Int64(Some(slop))) => {
                u64::try_from(slop).map_err(|_| format!("slop must not be negative, got {slop}"))?
            }
            _ => return Err(format!("slop must be an integer, got {slop}")),
        },
    };
    Ok(Some(u32::try_from(slop).unwrap_or(u32::MAX)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_phrase_slop_clamps_and_rejects() {
        for (slop, expected) in [
            (ScalarValue::Int64(Some(3)), Ok(Some(3))),
            (ScalarValue::Int8(Some(0)), Ok(Some(0))),
            (
                ScalarValue::Int64(Some(u32::MAX as i64 + 1)),
                Ok(Some(u32::MAX)),
            ),
            (
                ScalarValue::UInt64(Some(i64::MAX as u64 + 1)),
                Ok(Some(u32::MAX)),
            ),
            (ScalarValue::Int64(None), Ok(None)),
        ] {
            assert_eq!(phrase_slop(&slop), expected, "{slop:?}");
        }
        assert!(phrase_slop(&ScalarValue::Int32(Some(-1))).is_err());
        assert!(phrase_slop(&ScalarValue::Float64(Some(1.5))).is_err());
    }
}
