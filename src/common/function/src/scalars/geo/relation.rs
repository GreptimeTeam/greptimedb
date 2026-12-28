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

use std::fmt::Display;
use std::sync::Arc;

use datafusion_common::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder};
use datafusion_common::arrow::compute;
use datafusion_common::arrow::datatypes::DataType;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, Signature, Volatility};
use derive_more::Display;
use geo::algorithm::contains::Contains;
use geo::algorithm::intersects::Intersects;
use geo::algorithm::within::Within;
use geo_types::Geometry;

use crate::function::{Function, extract_args};
use crate::scalars::geo::wkt::parse_wkt;

/// Test if spatial relationship: contains
#[derive(Clone, Debug, Display)]
#[display("{}", self.name())]
pub(crate) struct STContains {
    signature: Signature,
}

impl Default for STContains {
    fn default() -> Self {
        Self {
            signature: Signature::string(2, Volatility::Stable),
        }
    }
}

impl StFunction for STContains {
    const NAME: &'static str = "st_contains";

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn invoke(g1: &Geometry, g2: &Geometry) -> bool {
        g1.contains(g2)
    }
}

/// Test if spatial relationship: within
#[derive(Clone, Debug, Display)]
#[display("{}", self.name())]
pub(crate) struct STWithin {
    signature: Signature,
}

impl Default for STWithin {
    fn default() -> Self {
        Self {
            signature: Signature::string(2, Volatility::Stable),
        }
    }
}

impl StFunction for STWithin {
    const NAME: &'static str = "st_within";

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn invoke(g1: &Geometry, g2: &Geometry) -> bool {
        g1.is_within(g2)
    }
}

/// Test if spatial relationship: within
#[derive(Clone, Debug, Display)]
#[display("{}", self.name())]
pub(crate) struct STIntersects {
    signature: Signature,
}

impl Default for STIntersects {
    fn default() -> Self {
        Self {
            signature: Signature::string(2, Volatility::Stable),
        }
    }
}

impl StFunction for STIntersects {
    const NAME: &'static str = "st_intersects";

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn invoke(g1: &Geometry, g2: &Geometry) -> bool {
        g1.intersects(g2)
    }
}

trait StFunction {
    const NAME: &'static str;

    fn signature(&self) -> &Signature;

    fn invoke(g1: &Geometry, g2: &Geometry) -> bool;
}

impl<T: StFunction + Display + Send + Sync> Function for T {
    fn name(&self) -> &str {
        T::NAME
    }

    fn return_type(&self, _: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn signature(&self) -> &Signature {
        self.signature()
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        // Keep a literal polygon out of the row-sized WKT arrays.
        match args.args.as_slice() {
            [ColumnarValue::Scalar(s), ColumnarValue::Array(column)]
                if let Some(wkt) = s.try_as_str() =>
            {
                return with_scalar::<T>(column, wkt, true);
            }
            [ColumnarValue::Array(column), ColumnarValue::Scalar(s)]
                if let Some(wkt) = s.try_as_str() =>
            {
                return with_scalar::<T>(column, wkt, false);
            }
            _ => {}
        }

        let [arg0, arg1] = extract_args(self.name(), &args)?;

        let arg0 = compute::cast(&arg0, &DataType::Utf8View)?;
        let wkt_this_vec = arg0.as_string_view();
        let arg1 = compute::cast(&arg1, &DataType::Utf8View)?;
        let wkt_that_vec = arg1.as_string_view();

        let size = wkt_this_vec.len();
        let mut builder = BooleanBuilder::with_capacity(size);

        for i in 0..size {
            let wkt_this = wkt_this_vec.is_valid(i).then(|| wkt_this_vec.value(i));
            let wkt_that = wkt_that_vec.is_valid(i).then(|| wkt_that_vec.value(i));

            let result = match (wkt_this, wkt_that) {
                (Some(wkt_this), Some(wkt_that)) => {
                    Some(T::invoke(&parse_wkt(wkt_this)?, &parse_wkt(wkt_that)?))
                }
                _ => None,
            };

            builder.append_option(result);
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Evaluates a relation against one constant WKT argument, in argument order.
fn with_scalar<T: StFunction>(
    column: &ArrayRef,
    scalar: Option<&str>,
    scalar_first: bool,
) -> datafusion_common::Result<ColumnarValue> {
    let values = compute::cast(column, &DataType::Utf8View)?;
    let Some(scalar) = scalar else {
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new_null(
            values.len(),
        ))));
    };

    let mut cached = None;
    let mut result = BooleanBuilder::with_capacity(values.len());
    for value in values.as_string_view().iter() {
        let Some(value) = value else {
            result.append_null();
            continue;
        };
        // Null pairs never parse either argument. At the first non-null pair,
        // preserve the left argument's error if both inputs are malformed.
        let matches = if scalar_first {
            T::invoke(parse_once(&mut cached, scalar)?, &parse_wkt(value)?)
        } else {
            T::invoke(&parse_wkt(value)?, parse_once(&mut cached, scalar)?)
        };
        result.append_value(matches);
    }
    Ok(ColumnarValue::Array(Arc::new(result.finish())))
}

fn parse_once<'a>(
    cached: &'a mut Option<Geometry>,
    wkt: &str,
) -> common_query::error::Result<&'a Geometry> {
    Ok(match cached {
        Some(geometry) => geometry,
        None => cached.insert(parse_wkt(wkt)?),
    })
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_common::arrow::array::StringArray;
    use datafusion_common::arrow::datatypes::Field;

    use super::*;

    fn evaluate(
        function: &dyn Function,
        scalar: ScalarValue,
        values: Vec<Option<&str>>,
        scalar_first: bool,
    ) -> datafusion_common::Result<ArrayRef> {
        let number_rows = values.len();
        let column = ColumnarValue::Array(Arc::new(StringArray::from(values)));
        let scalar = ColumnarValue::Scalar(scalar);
        let args = if scalar_first {
            vec![scalar, column]
        } else {
            vec![column, scalar]
        };
        function
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields: vec![],
                number_rows,
                return_field: Arc::new(Field::new("result", DataType::Boolean, true)),
                config_options: Arc::new(Default::default()),
            })?
            .into_array(number_rows)
    }

    #[test]
    fn scalar_polygon_on_either_side() {
        let polygon = "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))";
        let points = vec![
            None,
            Some("POINT(1 1)"),
            Some("POINT(7 2)"),
            Some("POINT(0 1)"),
        ];
        let inside = BooleanArray::from(vec![None, Some(true), Some(false), Some(false)]);
        let contains = evaluate(
            &STContains::default(),
            ScalarValue::Utf8(Some(polygon.into())),
            points.clone(),
            true,
        )
        .unwrap();
        let within = evaluate(
            &STWithin::default(),
            ScalarValue::LargeUtf8(Some(polygon.into())),
            points.clone(),
            false,
        )
        .unwrap();
        let intersects = evaluate(
            &STIntersects::default(),
            ScalarValue::Utf8View(Some(polygon.into())),
            points,
            true,
        )
        .unwrap();
        assert_eq!(contains.as_boolean(), &inside);
        assert_eq!(within.as_boolean(), &inside);
        assert_eq!(
            intersects.as_boolean(),
            &BooleanArray::from(vec![None, Some(true), Some(false), Some(true)])
        );
    }

    #[test]
    fn invalid_wkt_reports_left_argument_first() {
        let function = STContains::default();
        let scalar = ScalarValue::Utf8(Some("invalid".into()));
        for first in [true, false] {
            let error =
                evaluate(&function, scalar.clone(), vec![None, Some("POINT(")], first).unwrap_err();
            let left = if first { "invalid" } else { "POINT(" };
            let expected = datafusion_common::DataFusionError::from(parse_wkt(left).unwrap_err());
            assert_eq!(error.to_string(), expected.to_string());
        }
    }

    #[test]
    fn null_pairs_skip_invalid_wkt() {
        let function = STContains::default();
        for first in [false, true] {
            for values in [vec![], vec![None, None]] {
                let invalid = ScalarValue::Utf8(Some("invalid".into()));
                let len = values.len();
                let result = evaluate(&function, invalid, values, first).unwrap();
                assert_eq!(result.as_boolean(), &BooleanArray::new_null(len));
            }
            let result = evaluate(
                &function,
                ScalarValue::Utf8(None),
                vec![Some("invalid")],
                first,
            )
            .unwrap();
            assert!(result.is_null(0));
            assert!(
                evaluate(
                    &function,
                    ScalarValue::Utf8(Some("invalid".into())),
                    vec![None, Some("POINT(1 1)")],
                    first
                )
                .is_err()
            );
        }
    }
}
