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

//! PromQL date functions (`minute`, `hour`, `month`, `year`, `day_of_month`,
//! `day_of_week`, `day_of_year`, `days_in_month`) applied to sample values.
//!
//! Prometheus interprets a sample value as a Unix timestamp in seconds and
//! derives calendar fields from it with Go's `time` package. DataFusion's
//! `date_part` goes through Chrono, whose calendar stops at year 262143: a
//! finite value around 8.2e12 seconds or larger makes `date_part` return NULL,
//! and the empty-value filter then drops the sample. Prometheus instead keeps
//! the sample (e.g. `1e13` gives year 318857 and minute 46).
//!
//! The arithmetic is not duplicated here: every field delegates to
//! [`DateFunction::of_seconds`], the same Go-port used by the native PromQL
//! route in `map_time`. The UDF only fixes the per-function output type
//! (`year` is a float, every other field is an integer) and wraps the result
//! as an Arrow array.

use std::sync::Arc;

use datafusion::arrow::array::{AsArray, Float64Array, Int32Array};
use datafusion::arrow::datatypes::{DataType, Float64Type};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::map_time::DateFunction;

/// Which calendar field a `GoDatePart` instance extracts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DateUnit {
    Minute,
    Hour,
    Month,
    Year,
    DayOfMonth,
    DayOfWeek,
    DayOfYear,
    DaysInMonth,
}

impl DateUnit {
    fn udf_name(self) -> &'static str {
        match self {
            DateUnit::Minute => "prom_go_date_minute",
            DateUnit::Hour => "prom_go_date_hour",
            DateUnit::Month => "prom_go_date_month",
            DateUnit::Year => "prom_go_date_year",
            DateUnit::DayOfMonth => "prom_go_date_day_of_month",
            DateUnit::DayOfWeek => "prom_go_date_day_of_week",
            DateUnit::DayOfYear => "prom_go_date_day_of_year",
            DateUnit::DaysInMonth => "prom_go_date_days_in_month",
        }
    }

    /// The [`DateFunction`] whose `of_seconds` computes this field.
    fn date_function(self) -> DateFunction {
        match self {
            DateUnit::Minute => DateFunction::Minute,
            DateUnit::Hour => DateFunction::Hour,
            DateUnit::Month => DateFunction::Month,
            DateUnit::Year => DateFunction::Year,
            DateUnit::DayOfMonth => DateFunction::DayOfMonth,
            DateUnit::DayOfWeek => DateFunction::DayOfWeek,
            DateUnit::DayOfYear => DateFunction::DayOfYear,
            DateUnit::DaysInMonth => DateFunction::DaysInMonth,
        }
    }

    /// `year` can reach 292277026596 and does not fit Int32; Prometheus
    /// returns it as a float. All other fields fit Int32.
    fn returns_float(self) -> bool {
        matches!(self, DateUnit::Year)
    }
}

/// Extracts one calendar field from a sample value, delegating the Go date
/// arithmetic to [`DateFunction::of_seconds`]. One instance per [`DateUnit`]
/// so the return type is fixed.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct GoDatePart {
    unit: DateUnit,
    function: DateFunction,
    signature: Signature,
}

impl GoDatePart {
    pub fn scalar_udf(unit: DateUnit) -> ScalarUDF {
        ScalarUDF::new_from_impl(Self {
            unit,
            function: unit.date_function(),
            signature: Signature::uniform(1, vec![DataType::Float64], Volatility::Immutable),
        })
    }

    /// All date-part UDFs, for registering them where plans are decoded.
    pub fn all() -> Vec<ScalarUDF> {
        [
            DateUnit::Minute,
            DateUnit::Hour,
            DateUnit::Month,
            DateUnit::Year,
            DateUnit::DayOfMonth,
            DateUnit::DayOfWeek,
            DateUnit::DayOfYear,
            DateUnit::DaysInMonth,
        ]
        .into_iter()
        .map(Self::scalar_udf)
        .collect()
    }
}

impl ScalarUDFImpl for GoDatePart {
    fn name(&self) -> &str {
        self.unit.udf_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(if self.unit.returns_float() {
            DataType::Float64
        } else {
            DataType::Int32
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = arrays[0].as_primitive::<Float64Type>();

        if self.unit.returns_float() {
            let result: Float64Array = input
                .iter()
                .map(|v| v.map(|v| self.function.of_seconds(v)))
                .collect();
            Ok(ColumnarValue::Array(Arc::new(result)))
        } else {
            let result: Int32Array = input
                .iter()
                .map(|v| v.map(|v| self.function.of_seconds(v) as i32))
                .collect();
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(unit: DateUnit, value: f64) -> f64 {
        unit.date_function().of_seconds(value)
    }

    #[test]
    fn epoch_and_small_values() {
        assert_eq!(field(DateUnit::Year, 0.0), 1970.0);
        assert_eq!(field(DateUnit::Month, 0.0), 1.0);
        assert_eq!(field(DateUnit::DayOfMonth, 0.0), 1.0);
        assert_eq!(field(DateUnit::Hour, 0.0), 0.0);
        assert_eq!(field(DateUnit::Minute, 0.0), 0.0);
        assert_eq!(field(DateUnit::DayOfWeek, 0.0), 4.0);
        assert_eq!(field(DateUnit::DayOfYear, 0.0), 1.0);
        assert_eq!(field(DateUnit::DaysInMonth, 0.0), 31.0);

        assert_eq!(field(DateUnit::Minute, 120.0), 2.0);
        assert_eq!(field(DateUnit::Year, 1234567890.0), 2009.0);
        assert_eq!(field(DateUnit::Month, 1234567890.0), 2.0);
        assert_eq!(field(DateUnit::DayOfMonth, 1234567890.0), 13.0);
        assert_eq!(field(DateUnit::Hour, 1234567890.0), 23.0);
        assert_eq!(field(DateUnit::Minute, 1234567890.0), 31.0);
        assert_eq!(field(DateUnit::DayOfWeek, 1234567890.0), 5.0);
        assert_eq!(field(DateUnit::DayOfYear, 1234567890.0), 44.0);
    }

    #[test]
    fn nan_maps_to_minint() {
        // Go's `int64(NaN)` is i64::MIN on amd64, so Prometheus' official builds
        // report the MinInt64 instant, not the epoch.
        assert_eq!(field(DateUnit::Year, f64::NAN), 292277026596.0);
        assert_eq!(field(DateUnit::Month, f64::NAN), 12.0);
        assert_eq!(field(DateUnit::DayOfMonth, f64::NAN), 4.0);
        assert_eq!(field(DateUnit::Hour, f64::NAN), 15.0);
        assert_eq!(field(DateUnit::Minute, f64::NAN), 30.0);
    }

    #[test]
    fn negative_one_e13_is_before_year_zero() {
        assert_eq!(field(DateUnit::Year, -1e13), -314918.0);
        assert_eq!(field(DateUnit::Month, -1e13), 8.0);
        assert_eq!(field(DateUnit::DayOfMonth, -1e13), 13.0);
        assert_eq!(field(DateUnit::DayOfWeek, -1e13), 0.0);
        assert_eq!(field(DateUnit::Hour, -1e13), 6.0);
        assert_eq!(field(DateUnit::Minute, -1e13), 13.0);
        assert_eq!(field(DateUnit::DaysInMonth, -1e13), 31.0);
    }

    #[test]
    fn one_e13_is_not_dropped() {
        // The core of the maintainer's 11-04 review: Chrono returns NULL here.
        assert_eq!(field(DateUnit::Year, 1e13), 318857.0);
        assert_eq!(field(DateUnit::Minute, 1e13), 46.0);
        assert_eq!(field(DateUnit::DaysInMonth, 1e13), 31.0);
    }

    #[test]
    fn saturated_values_match_prometheus() {
        for v in [f64::INFINITY, f64::NEG_INFINITY, 1e19] {
            assert_eq!(field(DateUnit::Year, v), 292277026596.0, "value {v}");
            assert_eq!(field(DateUnit::Hour, v), 15.0, "value {v}");
            assert_eq!(field(DateUnit::Minute, v), 30.0, "value {v}");
            assert_eq!(field(DateUnit::DayOfWeek, v), 0.0, "value {v}");
            assert_eq!(field(DateUnit::DayOfYear, v), 339.0, "value {v}");
        }
    }

    #[test]
    fn leap_year_days_in_month() {
        assert_eq!(field(DateUnit::DaysInMonth, 1_676_555_423.0), 28.0); // 2023-02
        assert_eq!(field(DateUnit::DaysInMonth, 1_706_769_823.0), 29.0); // 2024-02
        assert_eq!(field(DateUnit::Year, 32_503_680_000.0), 3000.0);
    }
}
