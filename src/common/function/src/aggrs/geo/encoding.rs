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

use std::sync::Arc;

use arrow::array::AsArray;
use common_memory_manager::{CollectionInit, MemoryAccount, TrackVec};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::common::cast::as_primitive_array;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Accumulator as DfAccumulator, AggregateUDF, Volatility};
use datafusion::prelude::create_udaf;
use datafusion_common::ScalarValue;
use datafusion_common::cast::{as_list_array, as_struct_array};
use datatypes::arrow::array::{Float64Array, Int64Array, ListArray, StructArray};
use datatypes::arrow::datatypes::{
    DataType, Field, Float64Type, Int64Type, TimeUnit, TimestampNanosecondType,
};
use datatypes::compute::{self, sort_to_indices};

pub const JSON_ENCODE_PATH_NAME: &str = "json_encode_path";

const LATITUDE_FIELD: &str = "lat";
const LONGITUDE_FIELD: &str = "lng";
const TIMESTAMP_FIELD: &str = "timestamp";
const DEFAULT_LIST_FIELD_NAME: &str = "item";

#[derive(Debug)]
pub struct JsonEncodePathAccumulator {
    lat: TrackVec<Option<f64>>,
    lng: TrackVec<Option<f64>>,
    timestamp: TrackVec<Option<i64>>,
    account: MemoryAccount,
}

impl Default for JsonEncodePathAccumulator {
    fn default() -> Self {
        Self {
            lat: TrackVec::new(),
            lng: TrackVec::new(),
            timestamp: TrackVec::new(),
            account: MemoryAccount::default(),
        }
    }
}

impl Drop for JsonEncodePathAccumulator {
    fn drop(&mut self) {
        self.account.measure(|| {
            drop(std::mem::replace(&mut self.lat, TrackVec::new()));
            drop(std::mem::replace(&mut self.lng, TrackVec::new()));
            drop(std::mem::replace(&mut self.timestamp, TrackVec::new()));
        });
    }
}

impl JsonEncodePathAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn udf_impl() -> AggregateUDF {
        create_udaf(
            JSON_ENCODE_PATH_NAME,
            // Input types: lat, lng, timestamp
            vec![
                DataType::Float64,
                DataType::Float64,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ],
            // Output type: geojson compatible linestring
            Arc::new(DataType::Utf8),
            Volatility::Immutable,
            // Create the accumulator
            Arc::new(|_| Ok(Box::new(Self::new()))),
            // Intermediate state types
            Arc::new(vec![DataType::Struct(
                vec![
                    Field::new(
                        LATITUDE_FIELD,
                        DataType::List(Arc::new(Field::new(
                            DEFAULT_LIST_FIELD_NAME,
                            DataType::Float64,
                            true,
                        ))),
                        false,
                    ),
                    Field::new(
                        LONGITUDE_FIELD,
                        DataType::List(Arc::new(Field::new(
                            DEFAULT_LIST_FIELD_NAME,
                            DataType::Float64,
                            true,
                        ))),
                        false,
                    ),
                    Field::new(
                        TIMESTAMP_FIELD,
                        DataType::List(Arc::new(Field::new(
                            DEFAULT_LIST_FIELD_NAME,
                            DataType::Int64,
                            true,
                        ))),
                        false,
                    ),
                ]
                .into(),
            )]),
        )
    }
}

impl DfAccumulator for JsonEncodePathAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
        if values.len() != 3 {
            return Err(DataFusionError::Internal(format!(
                "Expected 3 columns for json_encode_path, got {}",
                values.len()
            )));
        }

        let lat_array = as_primitive_array::<Float64Type>(&values[0])?;
        let lng_array = as_primitive_array::<Float64Type>(&values[1])?;
        let ts_array = as_primitive_array::<TimestampNanosecondType>(&values[2])?;

        let size = lat_array.len();
        self.account.measure(|| {
            self.lat.reserve(size);
            self.lng.reserve(size);

            for idx in 0..size {
                self.lat.push(if lat_array.is_null(idx) {
                    None
                } else {
                    Some(lat_array.value(idx))
                });

                self.lng.push(if lng_array.is_null(idx) {
                    None
                } else {
                    Some(lng_array.value(idx))
                });

                self.timestamp.push(if ts_array.is_null(idx) {
                    None
                } else {
                    Some(ts_array.value(idx))
                });
            }
        });
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let unordered_lng_array = Float64Array::from_iter(self.lng.iter().copied());
        let unordered_lat_array = Float64Array::from_iter(self.lat.iter().copied());
        let ts_array = Int64Array::from_iter(self.timestamp.iter().copied());

        let ordered_indices = sort_to_indices(&ts_array, None, None)?;
        let lat_array = compute::take(&unordered_lat_array, &ordered_indices, None)?;
        let lng_array = compute::take(&unordered_lng_array, &ordered_indices, None)?;

        let len = ts_array.len();
        let lat_array = lat_array.as_primitive::<Float64Type>();
        let lng_array = lng_array.as_primitive::<Float64Type>();

        let mut coords = Vec::with_capacity(len);
        let lng_values = lng_array.values();
        let lat_values = lat_array.values();
        for (&lng, &lat) in lng_values.iter().zip(lat_values.iter()).take(len) {
            coords.push(vec![lng, lat]);
        }

        let result = serde_json::to_string(&coords)
            .map_err(|e| DataFusionError::Execution(format!("Failed to encode json, {}", e)))?;

        Ok(ScalarValue::Utf8(Some(result)))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.account.requested()
    }

    fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
        let lat_array = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(
            self.lat.iter().copied(),
        )]));
        let lng_array = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(
            self.lng.iter().copied(),
        )]));
        let ts_array = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([Some(
            self.timestamp.iter().copied(),
        )]));

        let state_struct = StructArray::new(
            vec![
                Field::new(
                    LATITUDE_FIELD,
                    DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
                    false,
                ),
                Field::new(
                    LONGITUDE_FIELD,
                    DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
                    false,
                ),
                Field::new(
                    TIMESTAMP_FIELD,
                    DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                    false,
                ),
            ]
            .into(),
            vec![lat_array, lng_array, ts_array],
            None,
        );

        Ok(vec![ScalarValue::Struct(Arc::new(state_struct))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
        if states.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "Expected 1 states for json_encode_path, got {}",
                states.len()
            )));
        }

        self.account.measure(|| -> DfResult<()> {
            let state = as_struct_array(&states[0])?;
            let lat_lists = as_list_array(state.column(0))?;
            let lng_lists = as_list_array(state.column(1))?;
            let ts_lists = as_list_array(state.column(2))?;
            (0..state.len()).try_for_each(|row| {
                if state.is_null(row) {
                    return Ok(());
                }
                let lat_list = lat_lists.value(row);
                let lng_list = lng_lists.value(row);
                let ts_list = ts_lists.value(row);

                self.lat
                    .extend(as_primitive_array::<Float64Type>(&lat_list)?);
                self.lng
                    .extend(as_primitive_array::<Float64Type>(&lng_list)?);
                self.timestamp
                    .extend(as_primitive_array::<Int64Type>(&ts_list)?);
                Ok(())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Float64Array, TimestampNanosecondArray};
    use datafusion::scalar::ScalarValue;

    use super::*;

    #[test]
    fn failed_merge_keeps_the_partial_allocation_until_drop() {
        let lat = ListArray::from_iter_primitive::<Float64Type, _, _>([Some([Some(1.0)])]);
        let integers = ListArray::from_iter_primitive::<Int64Type, _, _>([Some([Some(2)])]);
        // The second column has the wrong element type, after latitude has grown.
        let state = StructArray::try_from(vec![
            ("lat", Arc::new(lat) as ArrayRef),
            ("lng", Arc::new(integers.clone()) as ArrayRef),
            ("ts", Arc::new(integers) as ArrayRef),
        ])
        .unwrap();
        let mut acc = JsonEncodePathAccumulator::new();
        let account = acc.account.clone();
        assert!(acc.merge_batch(&[Arc::new(state)]).is_err());
        let bytes = acc.lat.capacity() * size_of::<Option<f64>>();
        assert!(bytes > 0);
        assert_eq!(account.requested(), bytes);
        let outer = MemoryAccount::default();
        let retained = outer.measure(|| {
            let retained = TrackVec::<u8>::with_capacity(bytes);
            drop(acc);
            retained
        });
        assert_eq!(outer.requested(), retained.capacity());
        assert_eq!(account.requested(), 0);
        outer.measure(|| drop(retained));
    }

    #[test]
    fn test_json_encode_path_basic() {
        let mut accumulator = JsonEncodePathAccumulator::new();

        // Create test data
        let lat_array = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0]));
        let lng_array = Arc::new(Float64Array::from(vec![4.0, 5.0, 6.0]));
        let ts_array = Arc::new(TimestampNanosecondArray::from(vec![100, 200, 300]));

        // Update batch
        accumulator
            .update_batch(&[lat_array, lng_array, ts_array])
            .unwrap();

        // Evaluate
        let result = accumulator.evaluate().unwrap();
        assert_eq!(
            result,
            ScalarValue::Utf8(Some("[[4.0,1.0],[5.0,2.0],[6.0,3.0]]".to_string()))
        );
    }

    #[test]
    fn test_json_encode_path_sort_by_timestamp() {
        let mut accumulator = JsonEncodePathAccumulator::new();

        // Create test data with unordered timestamps
        let lat_array = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0]));
        let lng_array = Arc::new(Float64Array::from(vec![4.0, 5.0, 6.0]));
        let ts_array = Arc::new(TimestampNanosecondArray::from(vec![300, 100, 200]));

        // Update batch
        accumulator
            .update_batch(&[lat_array, lng_array, ts_array])
            .unwrap();

        // Evaluate
        let result = accumulator.evaluate().unwrap();
        assert_eq!(
            result,
            ScalarValue::Utf8(Some("[[5.0,2.0],[6.0,3.0],[4.0,1.0]]".to_string()))
        );
    }

    #[test]
    fn test_json_encode_path_merge() {
        let mut accumulator1 = JsonEncodePathAccumulator::new();
        let mut accumulator2 = JsonEncodePathAccumulator::new();

        // Create test data for first accumulator
        let lat_array1 = Arc::new(Float64Array::from(vec![1.0]));
        let lng_array1 = Arc::new(Float64Array::from(vec![4.0]));
        let ts_array1 = Arc::new(TimestampNanosecondArray::from(vec![100]));

        // Create test data for second accumulator
        let lat_array2 = Arc::new(Float64Array::from(vec![2.0]));
        let lng_array2 = Arc::new(Float64Array::from(vec![5.0]));
        let ts_array2 = Arc::new(TimestampNanosecondArray::from(vec![200]));

        // Update batches
        accumulator1
            .update_batch(&[lat_array1, lng_array1, ts_array1])
            .unwrap();
        accumulator2
            .update_batch(&[lat_array2, lng_array2, ts_array2])
            .unwrap();

        // Get states
        let mut accumulator1 = std::thread::spawn(move || {
            assert!(accumulator1.size() > std::mem::size_of::<JsonEncodePathAccumulator>());
            accumulator1
        })
        .join()
        .unwrap();
        let state1 = accumulator1.state().unwrap();
        let state2 = accumulator2.state().unwrap();

        // Create a merged accumulator
        let mut merged = JsonEncodePathAccumulator::new();

        // Extract the struct arrays from the states
        let state_array1 = match &state1[0] {
            ScalarValue::Struct(array) => array.clone(),
            _ => panic!("Expected Struct scalar value"),
        };

        let state_array2 = match &state2[0] {
            ScalarValue::Struct(array) => array.clone(),
            _ => panic!("Expected Struct scalar value"),
        };

        // States from different partitions arrive as rows of one batch
        let states = compute::concat(&[state_array1.as_ref(), state_array2.as_ref()]).unwrap();
        let account = merged.account.clone();
        let empty_size = merged.size();
        merged = std::thread::spawn(move || {
            merged.merge_batch(&[states]).unwrap();
            merged
        })
        .join()
        .unwrap();
        assert!(merged.size() > empty_size);

        // Evaluate merged result
        let result = merged.evaluate().unwrap();
        assert_eq!(
            result,
            ScalarValue::Utf8(Some("[[4.0,1.0],[5.0,2.0]]".to_string()))
        );
        std::thread::spawn(move || drop(merged)).join().unwrap();
        assert_eq!(account.requested(), 0);
    }
}
