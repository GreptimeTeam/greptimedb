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

use std::any::Any;

use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use common_time::timestamp::TimeUnit;
use datatypes::prelude::ConcreteDataType;
use snafu::Location;
use snafu::prelude::*;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("Unknown proto column datatype: {}", datatype))]
    UnknownColumnDataType {
        datatype: i32,
        #[snafu(implicit)]
        location: Location,
        #[snafu(source)]
        error: prost::UnknownEnumValue,
    },

    #[snafu(display("Failed to create column datatype from {:?}", from))]
    IntoColumnDataType {
        from: ConcreteDataType,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to convert column default constraint, column: {}", column))]
    ConvertColumnDefaultConstraint {
        column: String,
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("Invalid column default constraint, column: {}", column))]
    InvalidColumnDefaultConstraint {
        column: String,
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("Invalid compression options for column {column}"))]
    InvalidColumnCompression {
        column: String,
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("Invalid fulltext options for column {column}"))]
    InvalidColumnFulltext {
        column: String,
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("Invalid path index options for column {column}"))]
    InvalidColumnPathIndex {
        column: String,
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("Failed to serialize JSON"))]
    SerializeJson {
        #[snafu(source)]
        error: serde_json::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid time unit: {time_unit}"))]
    InvalidTimeUnit {
        time_unit: i32,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Inconsistent time unit: {:?}", units))]
    InconsistentTimeUnit {
        units: Vec<TimeUnit>,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid decimal precision {} or scale {}", precision, scale))]
    InvalidDecimalType {
        precision: i32,
        scale: i32,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Invalid native JSON type: {source}"))]
    InvalidJsonNativeType {
        #[snafu(implicit)]
        location: Location,
        source: datatypes::error::Error,
    },

    #[snafu(display("Missing type extension for {} value", value_type))]
    MissingTypeExtension {
        value_type: &'static str,
        #[snafu(implicit)]
        location: Location,
    },
}

impl ErrorExt for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Error::UnknownColumnDataType { .. }
            | Error::InvalidTimeUnit { .. }
            | Error::InconsistentTimeUnit { .. }
            | Error::InvalidDecimalType { .. }
            | Error::MissingTypeExtension { .. } => StatusCode::InvalidArguments,
            Error::IntoColumnDataType { .. } | Error::SerializeJson { .. } => {
                StatusCode::Unexpected
            }
            Error::ConvertColumnDefaultConstraint { source, .. }
            | Error::InvalidColumnDefaultConstraint { source, .. }
            | Error::InvalidColumnCompression { source, .. }
            | Error::InvalidColumnFulltext { source, .. }
            | Error::InvalidColumnPathIndex { source, .. }
            | Error::InvalidJsonNativeType { source, .. } => source.status_code(),
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
