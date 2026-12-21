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

use std::collections::HashMap;

use api::prom_store::remote::WriteRequest;
use api::v1::{Row, RowInsertRequests, Rows};
use prost::Message;
use servers::prom_remote_write::decode::{PromSeriesProcessor, PromWriteRequest};
use servers::prom_remote_write::validation::PromValidationMode;
use servers::prom_store::to_grpc_row_insert_requests;
use servers::repeated_field::Clear;

fn sort_rows(rows: Rows) -> Rows {
    let permutation = permutation::sort_by_key(&rows.schema, |schema| schema.column_name.clone());
    let schema = permutation.apply_slice(&rows.schema);
    let mut inner_rows = vec![];
    for row in rows.rows {
        let values = permutation.apply_slice(&row.values);
        inner_rows.push(Row { values });
    }
    Rows {
        schema,
        rows: inner_rows,
    }
}

fn check_deserialized(
    prom_write_request: &mut PromWriteRequest,
    data: &[u8],
    expected_samples: usize,
    expected_rows: &RowInsertRequests,
) {
    let mut p = PromSeriesProcessor::default_processor();
    prom_write_request.clear();
    prom_write_request
        .decode(data.to_owned(), PromValidationMode::Strict, false, &mut p)
        .unwrap();

    let req = prom_write_request.as_row_insert_requests();

    let samples = req
        .ref_all_req()
        .filter_map(|r| r.rows.as_ref().map(|r| r.rows.len()))
        .sum::<usize>();
    let prom_rows = RowInsertRequests {
        inserts: req.all_req().collect::<Vec<_>>(),
    };

    assert_eq!(expected_samples, samples);
    assert_eq!(expected_rows.inserts.len(), prom_rows.inserts.len());

    let expected_rows_map = expected_rows
        .inserts
        .iter()
        .map(|insert| (insert.table_name.clone(), insert.rows.clone().unwrap()))
        .collect::<HashMap<_, _>>();

    for r in &prom_rows.inserts {
        let expected_rows = expected_rows_map.get(&r.table_name).unwrap().clone();
        assert_eq!(sort_rows(expected_rows), sort_rows(r.rows.clone().unwrap()));
    }
}

#[test]
fn test_decode_write_request() {
    let data = include_bytes!("../../benches/write_request.pb.data").as_slice();

    let (expected_rows, expected_samples) =
        to_grpc_row_insert_requests(&WriteRequest::decode(data).unwrap()).unwrap();

    let mut prom_write_request = PromWriteRequest::default();
    for _ in 0..3 {
        check_deserialized(
            &mut prom_write_request,
            data,
            expected_samples,
            &expected_rows,
        );
    }
}
