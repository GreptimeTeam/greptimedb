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

//! DataFusion adapter for PromQL date functions on sample values. Native PromQL's
//! calendar arithmetic also handles Unix seconds outside Chrono's range.

use std::sync::Arc;

use datafusion::arrow::array::{AsArray, Float64Array, Int32Array};
use datafusion::arrow::datatypes::{DataType, Float64Type};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::map_time::DateFunction;

/// Extracts a UTC calendar component from a sample value in Unix seconds.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct GoDatePart {
    function: DateFunction,
    signature: Signature,
}

impl GoDatePart {
    pub fn scalar_udf(function: DateFunction) -> ScalarUDF {
        ScalarUDF::new_from_impl(Self {
            function,
            signature: Signature::uniform(1, vec![DataType::Float64], Volatility::Immutable),
        })
    }

    /// All date-part UDFs, for registering them where plans are decoded.
    pub fn all() -> Vec<ScalarUDF> {
        [
            DateFunction::Minute,
            DateFunction::Hour,
            DateFunction::Month,
            DateFunction::Year,
            DateFunction::DayOfMonth,
            DateFunction::DayOfWeek,
            DateFunction::DayOfYear,
            DateFunction::DaysInMonth,
        ]
        .into_iter()
        .map(Self::scalar_udf)
        .collect()
    }
}

impl ScalarUDFImpl for GoDatePart {
    fn name(&self) -> &str {
        match self.function {
            DateFunction::Minute => "prom_go_date_minute",
            DateFunction::Hour => "prom_go_date_hour",
            DateFunction::Month => "prom_go_date_month",
            DateFunction::Year => "prom_go_date_year",
            DateFunction::DayOfMonth => "prom_go_date_day_of_month",
            DateFunction::DayOfWeek => "prom_go_date_day_of_week",
            DateFunction::DayOfYear => "prom_go_date_day_of_year",
            DateFunction::DaysInMonth => "prom_go_date_days_in_month",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(if self.function == DateFunction::Year {
            DataType::Float64
        } else {
            DataType::Int32
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let input = arrays[0].as_primitive::<Float64Type>();

        if self.function == DateFunction::Year {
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

    fn field(function: DateFunction, value: f64) -> f64 {
        function.of_seconds(value)
    }

    #[test]
    fn epoch_and_small_values() {
        assert_eq!(field(DateFunction::Year, 0.0), 1970.0);
        assert_eq!(field(DateFunction::Month, 0.0), 1.0);
        assert_eq!(field(DateFunction::DayOfMonth, 0.0), 1.0);
        assert_eq!(field(DateFunction::Hour, 0.0), 0.0);
        assert_eq!(field(DateFunction::Minute, 0.0), 0.0);
        assert_eq!(field(DateFunction::DayOfWeek, 0.0), 4.0);
        assert_eq!(field(DateFunction::DayOfYear, 0.0), 1.0);
        assert_eq!(field(DateFunction::DaysInMonth, 0.0), 31.0);

        assert_eq!(field(DateFunction::Minute, 120.0), 2.0);
        assert_eq!(field(DateFunction::Year, 1234567890.0), 2009.0);
        assert_eq!(field(DateFunction::Month, 1234567890.0), 2.0);
        assert_eq!(field(DateFunction::DayOfMonth, 1234567890.0), 13.0);
        assert_eq!(field(DateFunction::Hour, 1234567890.0), 23.0);
        assert_eq!(field(DateFunction::Minute, 1234567890.0), 31.0);
        assert_eq!(field(DateFunction::DayOfWeek, 1234567890.0), 5.0);
        assert_eq!(field(DateFunction::DayOfYear, 1234567890.0), 44.0);
    }

    #[test]
    fn nan_maps_to_minint() {
        // Go's `int64(NaN)` is i64::MIN on amd64, so Prometheus' official builds
        // report the MinInt64 instant, not the epoch.
        assert_eq!(field(DateFunction::Year, f64::NAN), 292277026596.0);
        assert_eq!(field(DateFunction::Month, f64::NAN), 12.0);
        assert_eq!(field(DateFunction::DayOfMonth, f64::NAN), 4.0);
        assert_eq!(field(DateFunction::Hour, f64::NAN), 15.0);
        assert_eq!(field(DateFunction::Minute, f64::NAN), 30.0);
    }

    #[test]
    fn negative_one_e13_is_before_year_zero() {
        assert_eq!(field(DateFunction::Year, -1e13), -314918.0);
        assert_eq!(field(DateFunction::Month, -1e13), 8.0);
        assert_eq!(field(DateFunction::DayOfMonth, -1e13), 13.0);
        assert_eq!(field(DateFunction::DayOfWeek, -1e13), 0.0);
        assert_eq!(field(DateFunction::Hour, -1e13), 6.0);
        assert_eq!(field(DateFunction::Minute, -1e13), 13.0);
        assert_eq!(field(DateFunction::DaysInMonth, -1e13), 31.0);
    }

    #[test]
    fn one_e13_is_not_dropped() {
        // The core of the maintainer's 11-04 review: Chrono returns NULL here.
        assert_eq!(field(DateFunction::Year, 1e13), 318857.0);
        assert_eq!(field(DateFunction::Minute, 1e13), 46.0);
        assert_eq!(field(DateFunction::DaysInMonth, 1e13), 31.0);
    }

    #[test]
    fn saturated_values_match_prometheus() {
        for v in [f64::INFINITY, f64::NEG_INFINITY, 1e19] {
            assert_eq!(field(DateFunction::Year, v), 292277026596.0, "value {v}");
            assert_eq!(field(DateFunction::Hour, v), 15.0, "value {v}");
            assert_eq!(field(DateFunction::Minute, v), 30.0, "value {v}");
            assert_eq!(field(DateFunction::DayOfWeek, v), 0.0, "value {v}");
            assert_eq!(field(DateFunction::DayOfYear, v), 339.0, "value {v}");
        }
    }

    #[test]
    fn leap_year_days_in_month() {
        assert_eq!(field(DateFunction::DaysInMonth, 1_676_555_423.0), 28.0); // 2023-02
        assert_eq!(field(DateFunction::DaysInMonth, 1_706_769_823.0), 29.0); // 2024-02
        assert_eq!(field(DateFunction::Year, 32_503_680_000.0), 3000.0);
    }
}
