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

use serde::Serialize;
use sqlparser::ast::{self, AnalyzeFormat};
use sqlparser_derive::{Visit, VisitMut};

#[derive(Debug, Clone, PartialEq, Eq, Visit, VisitMut, Serialize)]
pub enum Tql {
    Eval(TqlEval),
    Explain(TqlExplain),
    Analyze(TqlAnalyze),
}

impl Display for Tql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Tql::Eval(t) => t.fmt(f),
            Tql::Explain(t) => t.fmt(f),
            Tql::Analyze(t) => t.fmt(f),
        }
    }
}

fn format_tql(
    f: &mut std::fmt::Formatter<'_>,
    start: &str,
    end: &str,
    step: &str,
    lookback: Option<&str>,
    query: &str,
    alias: &Option<String>,
) -> std::fmt::Result {
    f.write_str("(")?;
    for timestamp in [start, end] {
        if timestamp.parse::<f64>().is_ok_and(f64::is_finite) {
            write!(f, "{timestamp}, ")?;
        } else {
            write!(f, "'{}', ", ast::escape_quoted_string(timestamp, '\''))?;
        }
    }
    write!(f, "'{step}'")?;
    if let Some(lookback) = lookback {
        write!(f, ", '{lookback}'")?;
    }
    if let Some(alias) = alias {
        write!(f, ") {query} AS {alias}")
    } else {
        write!(f, ") {query}")
    }
}

/// TQL EVAL (<start>, <end>, <step>, [lookback]) <promql> [AS alias]
#[derive(Debug, Clone, PartialEq, Eq, Visit, VisitMut, Serialize)]
pub struct TqlEval {
    pub start: String,
    pub end: String,
    pub step: String,
    pub lookback: Option<String>,
    pub query: String,
    pub alias: Option<String>,
}

impl Display for TqlEval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TQL EVAL ")?;
        format_tql(
            f,
            &self.start,
            &self.end,
            &self.step,
            self.lookback.as_deref(),
            &self.query,
            &self.alias,
        )
    }
}

/// TQL EXPLAIN [VERBOSE] [FORMAT format] [<start>, <end>, <step>, [lookback]] <promql> [AS alias]
/// doesn't execute the query but tells how the query would be executed (similar to SQL EXPLAIN).
#[derive(Debug, Clone, PartialEq, Eq, Visit, VisitMut, Serialize)]
pub struct TqlExplain {
    pub start: String,
    pub end: String,
    pub step: String,
    pub lookback: Option<String>,
    pub query: String,
    pub alias: Option<String>,
    pub is_verbose: bool,
    pub format: Option<AnalyzeFormat>,
}

impl Display for TqlExplain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TQL EXPLAIN ")?;
        if self.is_verbose {
            write!(f, "VERBOSE ")?;
        }
        if let Some(format) = &self.format {
            write!(f, "FORMAT {} ", format)?;
        }
        format_tql(
            f,
            &self.start,
            &self.end,
            &self.step,
            self.lookback.as_deref(),
            &self.query,
            &self.alias,
        )
    }
}

/// TQL ANALYZE [VERBOSE] [FORMAT format] (<start>, <end>, <step>, [lookback]) <promql> [AS alias]
/// executes the plan and tells the detailed per-step execution time (similar to SQL ANALYZE).
#[derive(Debug, Clone, PartialEq, Eq, Visit, VisitMut, Serialize)]
pub struct TqlAnalyze {
    pub start: String,
    pub end: String,
    pub step: String,
    pub lookback: Option<String>,
    pub query: String,
    pub alias: Option<String>,
    pub is_verbose: bool,
    pub format: Option<AnalyzeFormat>,
}

impl Display for TqlAnalyze {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TQL ANALYZE ")?;
        if self.is_verbose {
            write!(f, "VERBOSE ")?;
        }
        if let Some(format) = &self.format {
            write!(f, "FORMAT {} ", format)?;
        }
        format_tql(
            f,
            &self.start,
            &self.end,
            &self.step,
            self.lookback.as_deref(),
            &self.query,
            &self.alias,
        )
    }
}

/// Intermediate structure used to unify parameter mappings for various TQL operations.
///
/// This struct serves as a common parameter container for parsing TQL queries
/// and constructing corresponding TQL operations: `TqlEval`, `TqlAnalyze` or `TqlExplain`.
#[derive(Debug)]
pub struct TqlParameters {
    start: String,
    end: String,
    step: String,
    lookback: Option<String>,
    query: String,
    alias: Option<String>,
    pub is_verbose: bool,
    pub format: Option<AnalyzeFormat>,
}

impl TqlParameters {
    pub fn new(
        start: String,
        end: String,
        step: String,
        lookback: Option<String>,
        query: String,
        alias: Option<String>,
    ) -> Self {
        TqlParameters {
            start,
            end,
            step,
            lookback,
            query,
            alias,
            is_verbose: false,
            format: None,
        }
    }
}

impl From<TqlParameters> for TqlEval {
    fn from(params: TqlParameters) -> Self {
        TqlEval {
            start: params.start,
            end: params.end,
            step: params.step,
            lookback: params.lookback,
            query: params.query,
            alias: params.alias,
        }
    }
}

impl From<TqlParameters> for TqlExplain {
    fn from(params: TqlParameters) -> Self {
        TqlExplain {
            start: params.start,
            end: params.end,
            step: params.step,
            query: params.query,
            alias: params.alias,
            lookback: params.lookback,
            is_verbose: params.is_verbose,
            format: params.format,
        }
    }
}

impl From<TqlParameters> for TqlAnalyze {
    fn from(params: TqlParameters) -> Self {
        TqlAnalyze {
            start: params.start,
            end: params.end,
            step: params.step,
            query: params.query,
            alias: params.alias,
            lookback: params.lookback,
            is_verbose: params.is_verbose,
            format: params.format,
        }
    }
}
