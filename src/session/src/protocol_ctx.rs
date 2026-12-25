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

use ahash::HashSet;

/// Protocol specific context
/// for carrying options(like HTTP header options) within the query context
#[derive(Debug, Clone, Default)]
pub enum ProtocolCtx {
    #[default]
    None,
    OtlpMetric(OtlpMetricCtx),
    PromStore(PromStoreCtx),
}

impl ProtocolCtx {
    pub fn get_otlp_metric_ctx(&self) -> Option<&OtlpMetricCtx> {
        match self {
            ProtocolCtx::OtlpMetric(opt) => Some(opt),
            ProtocolCtx::None | ProtocolCtx::PromStore(_) => None,
        }
    }

    /// Returns the [PromStoreCtx] when this context belongs to Prometheus remote write.
    pub fn get_prom_store_ctx(&self) -> Option<&PromStoreCtx> {
        match self {
            ProtocolCtx::PromStore(opt) => Some(opt),
            ProtocolCtx::None | ProtocolCtx::OtlpMetric(_) => None,
        }
    }
}

/// The context information for Prometheus remote write ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromStoreCtx {
    /// Whether Prometheus remote write routes new tables through the metric engine.
    pub with_metric_engine: bool,
}

impl Default for PromStoreCtx {
    fn default() -> Self {
        Self {
            with_metric_engine: true,
        }
    }
}

/// The context information for OTLP metrics ingestion.
/// - `promote_all_resource_attrs`
///     If true, all resource attributes will be promoted to the final table schema.
/// - `resource_attrs`
///     If `promote_all_resource_attrs` is true, then the list is an exclude list from `ignore_resource_attrs`.
///     If `promote_all_resource_attrs` is false, then this list is a include list from `promote_resource_attrs`.
/// - `promote_scope_attrs`
///     If true, all scope attributes will be promoted to the final table schema.
///     Along with the scope name, scope version and scope schema URL.
/// - `with_metric_engine`
///     Use Metric Engine for auto-created tables and retain timestamp precision
///     until alignment with the destination table's time index.
#[derive(Debug, Clone, Default)]
pub struct OtlpMetricCtx {
    pub promote_all_resource_attrs: bool,
    pub resource_attrs: HashSet<String>,
    pub promote_scope_attrs: bool,
    pub with_metric_engine: bool,
    /// Set from the server's `otlp.experimental_enable_resource_info`; off
    /// means the resource descriptor is not synthesized at all.
    pub resource_info: bool,
    /// Set from the server's `otlp.store_exemplars`; off means exemplars are
    /// dropped and counted during metric preparation.
    pub store_exemplars: bool,
    pub metric_type: MetricType,
    pub metric_translation_strategy: OtlpMetricTranslationStrategy,
}

impl OtlpMetricCtx {
    pub fn set_metric_type(&mut self, metric_type: MetricType) {
        self.metric_type = metric_type;
    }
}

#[derive(Debug, Clone, Default)]
pub enum MetricType {
    // default value when initializing the context
    #[default]
    Init,
    NonMonotonicSum,
    MonotonicSum,
    Gauge,
    Histogram,
    ExponentialHistogram,
    Summary,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OtlpMetricTranslationStrategy {
    #[default]
    UnderscoreEscapingWithSuffixes,
    UnderscoreEscapingWithoutSuffixes,
    NoUtf8EscapingWithSuffixes,
    NoTranslation,
}

impl OtlpMetricTranslationStrategy {
    pub const VALUES: [&'static str; 4] = [
        "UnderscoreEscapingWithSuffixes",
        "UnderscoreEscapingWithoutSuffixes",
        "NoUTF8EscapingWithSuffixes",
        "NoTranslation",
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnderscoreEscapingWithSuffixes => "UnderscoreEscapingWithSuffixes",
            Self::UnderscoreEscapingWithoutSuffixes => "UnderscoreEscapingWithoutSuffixes",
            Self::NoUtf8EscapingWithSuffixes => "NoUTF8EscapingWithSuffixes",
            Self::NoTranslation => "NoTranslation",
        }
    }

    pub fn should_escape(self) -> bool {
        matches!(
            self,
            Self::UnderscoreEscapingWithSuffixes | Self::UnderscoreEscapingWithoutSuffixes
        )
    }

    pub fn should_add_suffixes(self) -> bool {
        matches!(
            self,
            Self::UnderscoreEscapingWithSuffixes | Self::NoUtf8EscapingWithSuffixes
        )
    }
}

impl std::str::FromStr for OtlpMetricTranslationStrategy {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "UnderscoreEscapingWithSuffixes" => Ok(Self::UnderscoreEscapingWithSuffixes),
            "UnderscoreEscapingWithoutSuffixes" => Ok(Self::UnderscoreEscapingWithoutSuffixes),
            "NoUTF8EscapingWithSuffixes" => Ok(Self::NoUtf8EscapingWithSuffixes),
            "NoTranslation" => Ok(Self::NoTranslation),
            _ => Err(()),
        }
    }
}

impl std::fmt::Display for OtlpMetricTranslationStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
