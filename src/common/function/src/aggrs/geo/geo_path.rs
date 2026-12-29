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

use common_memory_manager::{MemoryAccount, TrackVec};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::common::cast::as_primitive_array;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Accumulator as DfAccumulator, AggregateUDF, Volatility};
use datafusion::prelude::create_udaf;
use datafusion_common::ScalarValue;
use datafusion_common::cast::{as_list_array, as_struct_array};
use datafusion_common::utils::SingleRowListArrayBuilder;
use datatypes::arrow::array::{Float64Array, Int64Array, ListArray, StructArray};
use datatypes::arrow::datatypes::{
    DataType, Field, Float64Type, Int64Type, TimeUnit, TimestampNanosecondType,
};
use datatypes::compute::{self, sort_to_indices};

pub const GEO_PATH_NAME: &str = "geo_path";

const LATITUDE_FIELD: &str = "lat";
const LONGITUDE_FIELD: &str = "lng";
const TIMESTAMP_FIELD: &str = "timestamp";
const DEFAULT_LIST_FIELD_NAME: &str = "item";

#[derive(Debug)]
pub struct GeoPathAccumulator {
    lat: TrackVec<Option<f64>>,
    lng: TrackVec<Option<f64>>,
    timestamp: TrackVec<Option<i64>>,
    // Dropped last, so it publishes the vectors' deallocations on the dropping thread.
    account: MemoryAccount,
}

impl Default for GeoPathAccumulator {
    fn default() -> Self {
        let account = MemoryAccount::default();
        let allocator = account.allocator();
        Self {
            lat: TrackVec::new_in(allocator),
            lng: TrackVec::new_in(allocator),
            timestamp: TrackVec::new_in(allocator),
            account,
        }
    }
}

impl GeoPathAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn udf_impl() -> AggregateUDF {
        create_udaf(
            GEO_PATH_NAME,
            // Input types: lat, lng, timestamp
            vec![
                DataType::Float64,
                DataType::Float64,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ],
            // Output type: list of points {[lat], [lng]}
            Arc::new(DataType::Struct(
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
                ]
                .into(),
            )),
            Volatility::Immutable,
            // Create the accumulator
            Arc::new(|_| Ok(Box::new(GeoPathAccumulator::new()))),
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

impl DfAccumulator for GeoPathAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
        if values.len() != 3 {
            return Err(DataFusionError::Internal(format!(
                "Expected 3 columns for geo_path, got {}",
                values.len()
            )));
        }

        let lat_array = as_primitive_array::<Float64Type>(&values[0])?;
        let lng_array = as_primitive_array::<Float64Type>(&values[1])?;
        let ts_array = as_primitive_array::<TimestampNanosecondType>(&values[2])?;

        let size = lat_array.len();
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

        self.account.publish();
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let unordered_lng_array = Float64Array::from_iter(self.lng.iter().copied());
        let unordered_lat_array = Float64Array::from_iter(self.lat.iter().copied());
        let ts_array = Int64Array::from_iter(self.timestamp.iter().copied());

        let ordered_indices = sort_to_indices(&ts_array, None, None)?;
        let lat_array = compute::take(&unordered_lat_array, &ordered_indices, None)?;
        let lng_array = compute::take(&unordered_lng_array, &ordered_indices, None)?;

        let lat_list = Arc::new(SingleRowListArrayBuilder::new(lat_array).build_list_array());
        let lng_list = Arc::new(SingleRowListArrayBuilder::new(lng_array).build_list_array());

        let result = ScalarValue::Struct(Arc::new(StructArray::new(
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
            ]
            .into(),
            vec![lat_list, lng_list],
            None,
        )));

        Ok(result)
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
                "Expected 1 states for geo_path, got {}",
                states.len()
            )));
        }

        let state = as_struct_array(&states[0])?;
        let lat_lists = as_list_array(state.column(0))?;
        let lng_lists = as_list_array(state.column(1))?;
        let ts_lists = as_list_array(state.column(2))?;
        let result = (0..state.len()).try_for_each(|row| {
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
        });

        self.account.publish();
        result
    }
}

#[cfg(test)]
mod tests {
    use std::mem::size_of;

    use datafusion::arrow::array::{Float64Array, TimestampNanosecondArray};
    use datafusion::scalar::ScalarValue;

    use super::*;

    #[test]
    fn test_geo_path_memory_across_workers() {
        let mut accumulator = GeoPathAccumulator::new();
        let account = accumulator.account.clone();
        let observed = account.clone();
        let base = size_of::<GeoPathAccumulator>();
        accumulator
            .update_batch(&[
                Arc::new(Float64Array::from(vec![1.0; 3])),
                Arc::new(Float64Array::from(vec![2.0; 3])),
                Arc::new(TimestampNanosecondArray::from(vec![3_i64; 3])),
            ])
            .unwrap();
        let bytes = accumulator.lat.capacity() * size_of::<Option<f64>>()
            + accumulator.lng.capacity() * size_of::<Option<f64>>()
            + accumulator.timestamp.capacity() * size_of::<Option<i64>>();
        let lat_capacity = accumulator.lat.capacity();
        assert!(bytes > 0);
        let ScalarValue::Struct(state) = accumulator.state().unwrap().remove(0) else {
            panic!("Expected Struct scalar value");
        };
        // Force a reallocation regardless of the allocator's initial capacity.
        let states = vec![state.as_ref() as &dyn Array; lat_capacity / accumulator.lat.len() + 1];
        let states = compute::concat(&states).unwrap();
        let mut fields = state.fields().to_vec();
        let mut columns = state.columns().to_vec();
        columns[2] = columns[0].clone();
        fields[2] = Arc::new(Field::new(
            TIMESTAMP_FIELD,
            columns[2].data_type().clone(),
            false,
        ));
        let malformed = Arc::new(StructArray::new(fields.into(), columns, None));
        let accumulator = std::thread::spawn(move || {
            assert_eq!(observed.publish(), 0);
            assert_eq!(accumulator.size(), base + bytes);
            accumulator.merge_batch(&[states]).unwrap();
            assert_eq!(accumulator.account.publish(), 0);
            accumulator
        })
        .join()
        .unwrap();
        assert!(accumulator.lat.capacity() > lat_capacity);
        assert!(accumulator.size() > base + bytes);
        std::thread::spawn(move || drop(accumulator))
            .join()
            .unwrap();
        assert_eq!(account.requested(), 0);

        let mut accumulator = GeoPathAccumulator::new();
        let account = accumulator.account.clone();
        let accumulator = std::thread::spawn(move || {
            assert!(accumulator.merge_batch(&[malformed]).is_err());
            assert_eq!(accumulator.account.publish(), 0);
            accumulator
        })
        .join()
        .unwrap();
        assert_eq!(accumulator.lat.len(), 3);
        assert_eq!(accumulator.lng.len(), 3);
        assert_eq!(accumulator.timestamp.len(), 0);
        let bytes = accumulator.lat.capacity() * size_of::<Option<f64>>()
            + accumulator.lng.capacity() * size_of::<Option<f64>>()
            + accumulator.timestamp.capacity() * size_of::<Option<i64>>();
        assert!(bytes > 0);
        assert_eq!(account.requested(), bytes);
        assert_eq!(accumulator.size(), base + bytes);
        std::thread::spawn(move || drop(accumulator))
            .join()
            .unwrap();
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn test_geo_path_basic() {
        let mut accumulator = GeoPathAccumulator::new();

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
        if let ScalarValue::Struct(struct_array) = result {
            // Verify structure
            let fields = struct_array.fields().clone();
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[0].name(), LATITUDE_FIELD);
            assert_eq!(fields[1].name(), LONGITUDE_FIELD);

            // Verify data
            let columns = struct_array.columns();
            assert_eq!(columns.len(), 2);

            // Check latitude values
            let lat_list = as_list_array(&columns[0]).unwrap().value(0);
            let lat_array = as_primitive_array::<Float64Type>(&lat_list).unwrap();
            assert_eq!(lat_array.len(), 3);
            assert_eq!(lat_array.value(0), 1.0);
            assert_eq!(lat_array.value(1), 2.0);
            assert_eq!(lat_array.value(2), 3.0);

            // Check longitude values
            let lng_list = as_list_array(&columns[1]).unwrap().value(0);
            let lng_array = as_primitive_array::<Float64Type>(&lng_list).unwrap();
            assert_eq!(lng_array.len(), 3);
            assert_eq!(lng_array.value(0), 4.0);
            assert_eq!(lng_array.value(1), 5.0);
            assert_eq!(lng_array.value(2), 6.0);
        } else {
            panic!("Expected Struct scalar value");
        }
    }

    #[test]
    fn test_geo_path_sort_by_timestamp() {
        let mut accumulator = GeoPathAccumulator::new();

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
        if let ScalarValue::Struct(struct_array) = result {
            // Extract arrays
            let columns = struct_array.columns();

            // Check latitude values
            let lat_list = as_list_array(&columns[0]).unwrap().value(0);
            let lat_array = as_primitive_array::<Float64Type>(&lat_list).unwrap();
            assert_eq!(lat_array.len(), 3);
            assert_eq!(lat_array.value(0), 2.0); // timestamp 100
            assert_eq!(lat_array.value(1), 3.0); // timestamp 200
            assert_eq!(lat_array.value(2), 1.0); // timestamp 300

            // Check longitude values (should be sorted by timestamp)
            let lng_list = as_list_array(&columns[1]).unwrap().value(0);
            let lng_array = as_primitive_array::<Float64Type>(&lng_list).unwrap();
            assert_eq!(lng_array.len(), 3);
            assert_eq!(lng_array.value(0), 5.0); // timestamp 100
            assert_eq!(lng_array.value(1), 6.0); // timestamp 200
            assert_eq!(lng_array.value(2), 4.0); // timestamp 300
        } else {
            panic!("Expected Struct scalar value");
        }
    }

    #[test]
    fn test_geo_path_merge() {
        let mut accumulator1 = GeoPathAccumulator::new();
        let mut accumulator2 = GeoPathAccumulator::new();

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
        let expected1 = accumulator1.lat.capacity() * std::mem::size_of::<Option<f64>>()
            + accumulator1.lng.capacity() * std::mem::size_of::<Option<f64>>()
            + accumulator1.timestamp.capacity() * std::mem::size_of::<Option<i64>>();
        assert_eq!(
            accumulator1.size(),
            std::mem::size_of::<GeoPathAccumulator>() + expected1
        );
        let allocation1 = accumulator1.account.clone();
        let allocation2 = accumulator2.account.clone();
        let state1 = accumulator1.state().unwrap();
        let state2 = accumulator2.state().unwrap();
        drop(accumulator1);
        drop(accumulator2);
        assert_eq!(allocation1.requested(), 0);
        assert_eq!(allocation2.requested(), 0);

        // Create a merged accumulator
        let mut merged = GeoPathAccumulator::new();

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
        merged.merge_batch(&[states]).unwrap();

        // Evaluate merged result
        let result = merged.evaluate().unwrap();
        if let ScalarValue::Struct(struct_array) = result {
            // Extract arrays
            let columns = struct_array.columns();

            // Check latitude values
            let lat_list = as_list_array(&columns[0]).unwrap().value(0);
            let lat_array = as_primitive_array::<Float64Type>(&lat_list).unwrap();
            assert_eq!(lat_array.len(), 2);
            assert_eq!(lat_array.value(0), 1.0); // timestamp 100
            assert_eq!(lat_array.value(1), 2.0); // timestamp 200

            // Check longitude values (should be sorted by timestamp)
            let lng_list = as_list_array(&columns[1]).unwrap().value(0);
            let lng_array = as_primitive_array::<Float64Type>(&lng_list).unwrap();
            assert_eq!(lng_array.len(), 2);
            assert_eq!(lng_array.value(0), 4.0); // timestamp 100
            assert_eq!(lng_array.value(1), 5.0); // timestamp 200
        } else {
            panic!("Expected Struct scalar value");
        }
    }
}
