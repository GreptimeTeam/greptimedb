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

pub mod columnar_value;
pub mod error;
pub mod logical_plan;
pub mod native_histogram;
pub mod prelude;
pub mod prometheus;
pub mod promql_annotations;
pub mod request;
pub mod series_frame;
pub mod stream;
#[cfg(any(test, feature = "testing"))]
pub mod test_util;

use std::fmt::{Debug, Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use api::greptime_proto::v1::AddColumnLocation as Location;
use api::greptime_proto::v1::add_column_location::LocationType;
use common_error::ext::BoxedError;
use common_recordbatch::{
    RecordBatches, SendableRecordBatchMapper, SendableRecordBatchStream, map_dictionary_to_values,
    map_dictionary_to_values_schema,
};
use datafusion::physical_plan::ExecutionPlan;
use serde::{Deserialize, Serialize};
use snafu::IntoError;
use sqlparser::ast::Ident;
use sqlparser::keywords::{
    Keyword, RESERVED_FOR_COLUMN_ALIAS, RESERVED_FOR_IDENTIFIER, RESERVED_FOR_TABLE_ALIAS,
};
use sqlparser::tokenizer::Token;
use sqlparser_derive::{Visit, VisitMut};

/// new Output struct with output data(previously Output) and output meta
#[derive(Debug)]
pub struct Output {
    pub data: OutputData,
    pub meta: OutputMeta,
}

/// Original Output struct
/// carrying result data to response/client/user interface
pub enum OutputData {
    AffectedRows(OutputRows),
    RecordBatches(RecordBatches),
    Stream(SendableRecordBatchStream),
}

impl OutputData {
    /// Consume the data to pretty printed string.
    pub async fn pretty_print(self) -> String {
        match self {
            OutputData::AffectedRows(x) => {
                format!("Affected Rows: {x}")
            }
            OutputData::RecordBatches(x) => x.pretty_print().unwrap_or_else(|e| e.to_string()),
            OutputData::Stream(x) => common_recordbatch::util::collect_batches(x)
                .await
                .and_then(|x| x.pretty_print())
                .unwrap_or_else(|e| e.to_string()),
        }
    }
}

/// OutputMeta stores meta information produced/generated during the execution
#[derive(Debug, Default)]
pub struct OutputMeta {
    /// May exist for query output. One can retrieve execution metrics from this plan.
    pub plan: Option<Arc<dyn ExecutionPlan>>,
    pub cost: OutputCost,
    /// Process-local storage results retained for asynchronous batching or confirmed writes.
    /// Callers needing confirmed writes must await these. Dropping them does not cancel writes.
    pub write_completions: Vec<WriteCompletion>,
}

/// Storage outcome of an already accepted write, whether synchronous or asynchronous.
pub struct WriteCompletion(Pin<Box<dyn Future<Output = WriteProgress> + Send>>);

/// Acknowledged rows for one original input, even when another part failed.
/// Failed or lost acknowledgements do not establish how many rows were persisted.
#[derive(Debug, Default, Clone)]
pub struct WriteProgress {
    pub affected_rows: usize,
    pub error: Option<Arc<BoxedError>>,
}

impl WriteProgress {
    pub fn failed(error: BoxedError) -> Self {
        Self {
            affected_rows: 0,
            error: Some(Arc::new(error)),
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.affected_rows += other.affected_rows;
        if self.error.is_none() {
            self.error = other.error;
        }
    }

    pub fn into_result(self) -> Result<usize, BoxedError> {
        match self.error {
            Some(error) => Err(BoxedError::new(error::StorageWriteSnafu.into_error(error))),
            None => Ok(self.affected_rows),
        }
    }
}

impl WriteCompletion {
    /// Wraps the storage result without changing how the write is scheduled.
    /// Success reports zero affected rows; use [`Self::with_progress`] for counted writes.
    pub fn new(completion: impl Future<Output = Result<(), BoxedError>> + Send + 'static) -> Self {
        Self::with_progress(async move {
            match completion.await {
                Ok(()) => WriteProgress::default(),
                Err(error) => WriteProgress::failed(error),
            }
        })
    }

    pub fn with_progress(completion: impl Future<Output = WriteProgress> + Send + 'static) -> Self {
        Self(Box::pin(completion))
    }

    pub async fn progress(self) -> WriteProgress {
        self.0.await
    }

    /// Waits for storage success or failure, independently of queue admission.
    pub async fn wait(self) -> Result<(), BoxedError> {
        self.0.await.into_result().map(|_| ())
    }
}

impl Debug for WriteCompletion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteCompletion").finish_non_exhaustive()
    }
}

impl Output {
    /// Observes every dispatched completion before returning any failure.
    pub async fn write_progress(self) -> WriteProgress {
        if self.meta.write_completions.is_empty() {
            return WriteProgress {
                affected_rows: self.extract_rows_and_cost().0,
                error: None,
            };
        }
        let mut progress = WriteProgress::default();
        for completion in self.meta.write_completions {
            progress.merge(completion.progress().await);
        }
        progress
    }
    pub fn new_with_affected_rows(affected_rows: OutputRows) -> Self {
        Self {
            data: OutputData::AffectedRows(affected_rows),
            meta: Default::default(),
        }
    }

    pub fn new_with_record_batches(recordbatches: RecordBatches) -> Self {
        Self {
            data: OutputData::RecordBatches(recordbatches),
            meta: Default::default(),
        }
    }

    pub fn new_with_stream(stream: SendableRecordBatchStream) -> Self {
        Self {
            data: OutputData::Stream(stream),
            meta: Default::default(),
        }
    }

    pub fn new(data: OutputData, meta: OutputMeta) -> Self {
        Self { data, meta }
    }

    /// Expands dictionary arrays before exposing a query result to a client.
    pub fn map_dictionary_to_values(self) -> common_recordbatch::error::Result<Self> {
        let Self { data, meta } = self;
        let data = match data {
            OutputData::AffectedRows(rows) => OutputData::AffectedRows(rows),
            OutputData::RecordBatches(record_batches) => {
                let original_schema = record_batches.schema();
                let (mapped_schema, apply_mapper) =
                    map_dictionary_to_values_schema(original_schema.clone());
                if !apply_mapper {
                    OutputData::RecordBatches(record_batches)
                } else {
                    let batches = record_batches
                        .into_iter()
                        .map(|batch| {
                            map_dictionary_to_values(batch, &original_schema, &mapped_schema)
                        })
                        .collect::<common_recordbatch::error::Result<Vec<_>>>()?;
                    OutputData::RecordBatches(RecordBatches::try_new(mapped_schema, batches)?)
                }
            }
            OutputData::Stream(stream) => {
                let (_, apply_mapper) = map_dictionary_to_values_schema(stream.schema());
                if apply_mapper {
                    OutputData::Stream(Box::pin(SendableRecordBatchMapper::new(
                        stream,
                        map_dictionary_to_values,
                        map_dictionary_to_values_schema,
                    )))
                } else {
                    OutputData::Stream(stream)
                }
            }
        };
        Ok(Self { data, meta })
    }

    pub fn extract_rows_and_cost(&self) -> (OutputRows, OutputCost) {
        match self.data {
            OutputData::AffectedRows(rows) => (rows, self.meta.cost),
            _ => (0, self.meta.cost),
        }
    }
}

impl Debug for OutputData {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            OutputData::AffectedRows(rows) => write!(f, "OutputData::AffectedRows({rows})"),
            OutputData::RecordBatches(recordbatches) => {
                write!(f, "OutputData::RecordBatches({recordbatches:?})")
            }
            OutputData::Stream(s) => {
                write!(f, "OutputData::Stream(<{}>)", s.name())
            }
        }
    }
}

impl OutputMeta {
    pub fn new(plan: Option<Arc<dyn ExecutionPlan>>, cost: usize) -> Self {
        Self {
            plan,
            cost,
            ..Default::default()
        }
    }

    pub fn new_with_plan(plan: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            plan: Some(plan),
            cost: 0,
            ..Default::default()
        }
    }

    pub fn new_with_cost(cost: usize) -> Self {
        Self {
            cost,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Visit, VisitMut)]
pub enum AddColumnLocation {
    First,
    After { column_name: String },
}

/// Renders a stored name so that re-parsing it yields the same name: plain
/// lowercase identifiers that the grammar still reads as a name stay bare,
/// anything else is delimited.
pub fn ident_for_name(quote: char, name: &str) -> Ident {
    let mut chars = name.chars();
    let plain = matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');

    if plain && !is_reserved_name(name) {
        Ident::new(name)
    } else {
        Ident::with_quote(quote, name)
    }
}

/// Shape alone is not enough: `null`/`true`/`false` are literals, and the
/// parser's reserved lists cover words it will not read as a bare name.
fn is_reserved_name(name: &str) -> bool {
    let keyword = match Token::make_word(name, None) {
        Token::Word(word) => word.keyword,
        _ => return false,
    };

    matches!(keyword, Keyword::NULL | Keyword::TRUE | Keyword::FALSE)
        || RESERVED_FOR_TABLE_ALIAS.contains(&keyword)
        || RESERVED_FOR_COLUMN_ALIAS.contains(&keyword)
        || RESERVED_FOR_IDENTIFIER.contains(&keyword)
}

impl Display for AddColumnLocation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            AddColumnLocation::First => write!(f, r#"FIRST"#),
            AddColumnLocation::After { column_name } => {
                write!(f, r#"AFTER {}"#, ident_for_name('"', column_name))
            }
        }
    }
}

impl From<&AddColumnLocation> for Location {
    fn from(value: &AddColumnLocation) -> Self {
        match value {
            AddColumnLocation::First => Location {
                location_type: LocationType::First.into(),
                after_column_name: String::default(),
            },
            AddColumnLocation::After { column_name } => Location {
                location_type: LocationType::After.into(),
                after_column_name: column_name.clone(),
            },
        }
    }
}

pub type OutputRows = usize;
pub type OutputCost = usize;

#[cfg(test)]
mod tests {
    use super::ident_for_name;

    #[test]
    fn test_ident_for_name_delimits_only_what_must_be_delimited() {
        for (name, expected) in [
            ("", "\"\""),
            ("_", "_"),
            ("_1", "_1"),
            ("a_b", "a_b"),
            ("A", "\"A\""),
            ("a.b", "\"a.b\""),
            (r#"a"b"#, r#""a""b""#),
            ("null", "\"null\""),
            ("select", "\"select\""),
            ("true", "\"true\""),
            ("interval", "\"interval\""),
            ("0a", "\"0a\""),
            ("数据库", "\"数据库\""),
            // `time` is a keyword but not reserved in identifier position.
            ("time", "time"),
        ] {
            assert_eq!(
                ident_for_name('"', name).to_string(),
                expected,
                "name: {name}"
            );
        }
    }
}
