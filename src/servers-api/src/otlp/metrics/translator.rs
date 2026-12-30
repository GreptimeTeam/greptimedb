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

use std::borrow::Cow;

use otel_arrow_rust::proto::opentelemetry::metrics::v1::Metric;
use session::protocol_ctx::{MetricType, OtlpMetricTranslationStrategy};

const UNDERSCORE: &str = "_";
const TOTAL: &str = "total";
const RATIO: &str = "ratio";
const PER_PREFIX: &str = "per_";

fn main_unit(unit: &str) -> Option<&'static str> {
    Some(match unit {
        // Time
        "d" => "days",
        "h" => "hours",
        "min" => "minutes",
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        // Bytes
        "By" => "bytes",
        "KiBy" => "kibibytes",
        "MiBy" => "mebibytes",
        "GiBy" => "gibibytes",
        "TiBy" => "tibibytes",
        "KBy" => "kilobytes",
        "MBy" => "megabytes",
        "GBy" => "gigabytes",
        "TBy" => "terabytes",
        // SI
        "m" => "meters",
        "V" => "volts",
        "A" => "amperes",
        "J" => "joules",
        "W" => "watts",
        "g" => "grams",
        // Misc
        "Cel" => "celsius",
        "Hz" => "hertz",
        "1" => "",
        "%" => "percent",
        _ => return None,
    })
}

fn per_unit(unit: &str) -> Option<&'static str> {
    Some(match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        "mo" => "month",
        "y" => "year",
        _ => return None,
    })
}

pub fn translate_metric_name(
    metric: &Metric,
    metric_type: &MetricType,
    strategy: OtlpMetricTranslationStrategy,
) -> String {
    match (strategy.should_escape(), strategy.should_add_suffixes()) {
        (true, true) => normalize_metric_name(metric, metric_type),
        (true, false) => normalize_metric_name_without_suffixes(&metric.name),
        (false, true) => build_utf8_metric_name(&metric.name, &metric.unit, metric_type),
        (false, false) => metric.name.clone(),
    }
}

pub fn translate_label_name(name: &str, strategy: OtlpMetricTranslationStrategy) -> String {
    if strategy.should_escape() {
        normalize_label_name(name)
    } else {
        name.to_string()
    }
}

// See https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/145942706622aba5c276ca47f48df438228bfea4/pkg/translator/prometheus/normalize_name.go#L55
pub fn normalize_metric_name(metric: &Metric, metric_type: &MetricType) -> String {
    normalize_metric_name_with_suffixes(&metric.name, &metric.unit, metric_type)
}

fn normalize_metric_name_with_suffixes(name: &str, unit: &str, metric_type: &MetricType) -> String {
    let mut name_tokens = metric_name_tokens(name);

    let (main, per) = build_clean_unit_suffix(unit);
    if let Some(main) = main.as_deref()
        && !name_tokens.contains(&main)
    {
        name_tokens.push(main);
    }
    if let Some(per) = per.as_deref()
        && !name_tokens.contains(&per)
    {
        name_tokens.push("per");
        name_tokens.push(per);
    }

    if matches!(metric_type, MetricType::MonotonicSum) {
        name_tokens.retain(|t| *t != TOTAL);
        name_tokens.push(TOTAL);
    }

    if unit == "1" && matches!(metric_type, MetricType::Gauge) {
        name_tokens.retain(|t| *t != RATIO);
        name_tokens.push(RATIO);
    }

    prefix_digit_metric_name(name_tokens.join(UNDERSCORE))
}

fn normalize_metric_name_without_suffixes(name: &str) -> String {
    prefix_digit_metric_name(clean_unit_name(name))
}

fn metric_name_tokens(name: &str) -> Vec<&str> {
    name.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|token| !token.is_empty())
        .collect()
}

fn prefix_digit_metric_name(name: String) -> String {
    if let Some((_, first)) = name.char_indices().next()
        && first.is_ascii_digit()
    {
        format!("_{}", name)
    } else {
        name
    }
}

fn build_utf8_metric_name(input_name: &str, unit: &str, metric_type: &MetricType) -> String {
    let mut name = input_name;

    let append_ratio = unit == "1" && matches!(metric_type, MetricType::Gauge);
    if append_ratio {
        name = trim_suffix_and_delimiter(name, RATIO);
    }

    let append_total = matches!(metric_type, MetricType::MonotonicSum);
    if append_total {
        name = trim_suffix_and_delimiter(name, TOTAL);
    }

    let (main_unit_suffix, per) = build_unit_suffixes(unit);
    let per_unit_suffix = (!per.is_empty()).then(|| format!("{PER_PREFIX}{per}"));
    if let Some(suffix) = &per_unit_suffix {
        name = trim_suffix_and_delimiter(name, suffix);
    }

    let mut name = name.to_owned();
    if !main_unit_suffix.is_empty() && !name.ends_with(main_unit_suffix) {
        name.push('_');
        name.push_str(main_unit_suffix);
    }
    if let Some(suffix) = per_unit_suffix {
        name.push('_');
        name.push_str(&suffix);
    }
    if append_total {
        name.push_str("_total");
    }
    if append_ratio {
        name.push_str("_ratio");
    }

    name
}

fn trim_suffix_and_delimiter<'a>(name: &'a str, suffix: &str) -> &'a str {
    name.strip_suffix(suffix)
        .and_then(|prefix| prefix.strip_suffix('_'))
        .filter(|prefix| !prefix.is_empty())
        .unwrap_or(name)
}

fn build_clean_unit_suffix(unit: &str) -> (Option<String>, Option<String>) {
    let (main, per) = build_unit_suffixes(unit);
    let main = clean_unit_name(main);
    let per = clean_unit_name(per);

    (
        (!main.is_empty()).then_some(main),
        (!per.is_empty()).then_some(per),
    )
}

/// Converts a UCUM unit to its Prometheus/OpenMetrics unit word.
pub fn ucum_to_openmetrics_unit(unit: &str) -> String {
    if unit == "1" {
        return "ratios".to_string();
    }

    match build_clean_unit_suffix(unit) {
        (Some(main), Some(per)) => format!("{main}_per_{per}"),
        (Some(main), None) => main,
        (None, Some(per)) => format!("per_{per}"),
        (None, None) => String::new(),
    }
}

fn build_unit_suffixes(unit: &str) -> (&str, &str) {
    let (main, per) = unit.split_once('/').unwrap_or((unit, ""));
    (unit_suffix(main, main_unit), unit_suffix(per, per_unit))
}

fn unit_suffix(unit_str: &str, lookup: fn(&str) -> Option<&'static str>) -> &str {
    let unit = unit_str.trim();
    if unit.is_empty() || unit.contains(['{', '}']) {
        return "";
    }
    lookup(unit).unwrap_or(unit)
}

pub(crate) fn clean_unit_name(name: &str) -> String {
    let mut result = String::with_capacity(name.len());
    let mut separator = false;
    for c in name.chars() {
        if c.is_ascii_alphanumeric() {
            if separator {
                result.push('_');
                separator = false;
            }
            result.push(c);
        } else {
            separator = !result.is_empty();
        }
    }
    result
}

pub fn normalize_label_name(name: &str) -> String {
    normalize_label(name).into_owned()
}

fn normalize_label(name: &str) -> Cow<'_, str> {
    let mut chars = name.chars();
    let prefix = match chars.next() {
        Some(c) if c.is_ascii_digit() => "key_",
        Some(c)
            if !c.is_ascii_alphanumeric()
                && chars.next().is_none_or(|c| c.is_ascii_alphanumeric()) =>
        {
            "key"
        }
        _ => "",
    };
    let mut result = Cow::Borrowed(name);
    for (i, c) in name.char_indices() {
        let escaped = if c.is_ascii_alphanumeric() { c } else { '_' };
        if let Cow::Owned(out) = &mut result {
            out.push(escaped);
        } else if c != escaped || !prefix.is_empty() {
            let mut out = String::with_capacity(prefix.len() + name.len());
            out.push_str(prefix);
            out.push_str(&name[..i]);
            out.push(escaped);
            result = Cow::Owned(out);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use otel_arrow_rust::proto::opentelemetry::metrics::v1::Metric;
    use session::protocol_ctx::OtlpMetricTranslationStrategy::{
        NoTranslation, NoUtf8EscapingWithSuffixes, UnderscoreEscapingWithSuffixes,
        UnderscoreEscapingWithoutSuffixes,
    };

    use super::*;

    #[test]
    fn test_translate_metric_name_strategies() {
        let metric = Metric {
            name: "http.server.duration_total".to_string(),
            unit: "s".to_string(),
            ..Default::default()
        };

        assert_eq!(
            translate_metric_name(
                &metric,
                &MetricType::MonotonicSum,
                UnderscoreEscapingWithSuffixes
            ),
            "http_server_duration_seconds_total"
        );
        assert_eq!(
            translate_metric_name(
                &metric,
                &MetricType::MonotonicSum,
                UnderscoreEscapingWithoutSuffixes,
            ),
            "http_server_duration_total"
        );
        assert_eq!(
            translate_metric_name(
                &metric,
                &MetricType::MonotonicSum,
                NoUtf8EscapingWithSuffixes
            ),
            "http.server.duration_seconds_total"
        );
        assert_eq!(
            translate_metric_name(&metric, &MetricType::MonotonicSum, NoTranslation),
            "http.server.duration_total"
        );
    }

    #[test]
    fn test_translate_metric_name_no_utf8_suffix_ordering() {
        let metric = Metric {
            name: "request.rate_per_second_total".to_string(),
            unit: "1/s".to_string(),
            ..Default::default()
        };
        assert_eq!(
            translate_metric_name(
                &metric,
                &MetricType::MonotonicSum,
                NoUtf8EscapingWithSuffixes
            ),
            "request.rate_per_second_total"
        );

        let metric = Metric {
            name: "cpu.utilization_ratio".to_string(),
            unit: "1".to_string(),
            ..Default::default()
        };
        assert_eq!(
            translate_metric_name(&metric, &MetricType::Gauge, NoUtf8EscapingWithSuffixes),
            "cpu.utilization_ratio"
        );

        let metric = Metric {
            name: "subtotal".to_string(),
            ..Default::default()
        };
        assert_eq!(
            translate_metric_name(
                &metric,
                &MetricType::MonotonicSum,
                NoUtf8EscapingWithSuffixes
            ),
            "subtotal_total"
        );

        let metric = Metric {
            name: "utilizationratio".to_string(),
            unit: "1".to_string(),
            ..Default::default()
        };
        assert_eq!(
            translate_metric_name(&metric, &MetricType::Gauge, NoUtf8EscapingWithSuffixes),
            "utilizationratio_ratio"
        );
    }

    #[test]
    fn test_translate_metric_name_prometheus_style_units_for_all_strategies() {
        let cases = [
            (
                Metric {
                    name: "duration.latency".to_string(),
                    unit: "ms".to_string(),
                    ..Default::default()
                },
                MetricType::Gauge,
                [
                    (
                        UnderscoreEscapingWithSuffixes,
                        "duration_latency_milliseconds",
                    ),
                    (UnderscoreEscapingWithoutSuffixes, "duration_latency"),
                    (NoUtf8EscapingWithSuffixes, "duration.latency_milliseconds"),
                    (NoTranslation, "duration.latency"),
                ],
            ),
            (
                Metric {
                    name: "disk.io".to_string(),
                    unit: "By".to_string(),
                    ..Default::default()
                },
                MetricType::MonotonicSum,
                [
                    (UnderscoreEscapingWithSuffixes, "disk_io_bytes_total"),
                    (UnderscoreEscapingWithoutSuffixes, "disk_io"),
                    (NoUtf8EscapingWithSuffixes, "disk.io_bytes_total"),
                    (NoTranslation, "disk.io"),
                ],
            ),
            (
                Metric {
                    name: "cpu.utilization".to_string(),
                    unit: "%".to_string(),
                    ..Default::default()
                },
                MetricType::Gauge,
                [
                    (UnderscoreEscapingWithSuffixes, "cpu_utilization_percent"),
                    (UnderscoreEscapingWithoutSuffixes, "cpu_utilization"),
                    (NoUtf8EscapingWithSuffixes, "cpu.utilization_percent"),
                    (NoTranslation, "cpu.utilization"),
                ],
            ),
            (
                Metric {
                    name: "request.rate".to_string(),
                    unit: "1/s".to_string(),
                    ..Default::default()
                },
                MetricType::MonotonicSum,
                [
                    (
                        UnderscoreEscapingWithSuffixes,
                        "request_rate_per_second_total",
                    ),
                    (UnderscoreEscapingWithoutSuffixes, "request_rate"),
                    (NoUtf8EscapingWithSuffixes, "request.rate_per_second_total"),
                    (NoTranslation, "request.rate"),
                ],
            ),
            (
                Metric {
                    name: "queue.depth".to_string(),
                    unit: "{items}".to_string(),
                    ..Default::default()
                },
                MetricType::Gauge,
                [
                    (UnderscoreEscapingWithSuffixes, "queue_depth"),
                    (UnderscoreEscapingWithoutSuffixes, "queue_depth"),
                    (NoUtf8EscapingWithSuffixes, "queue.depth"),
                    (NoTranslation, "queue.depth"),
                ],
            ),
        ];

        for (metric, metric_type, expectations) in cases {
            for (strategy, expected) in expectations {
                assert_eq!(
                    translate_metric_name(&metric, &metric_type, strategy),
                    expected,
                    "metric: {}, unit: {}, type: {:?}, strategy: {:?}",
                    metric.name,
                    metric.unit,
                    metric_type,
                    strategy
                );
            }
        }
    }

    #[test]
    fn test_translate_label_name_strategies() {
        assert_eq!(
            translate_label_name("service.name", UnderscoreEscapingWithSuffixes),
            "service_name"
        );
        assert_eq!(
            translate_label_name("_foo", UnderscoreEscapingWithoutSuffixes),
            "key_foo"
        );
        assert_eq!(
            translate_label_name("service.name", NoUtf8EscapingWithSuffixes),
            "service.name"
        );
        assert_eq!(translate_label_name("_foo", NoTranslation), "_foo");
    }

    #[test]
    fn test_clean_unit_name() {
        assert_eq!(clean_unit_name("faults"), "faults");
        assert_eq!(clean_unit_name("{faults}"), "faults");
        assert_eq!(clean_unit_name("req/sec"), "req_sec");
        assert_eq!(clean_unit_name("m/s"), "m_s");
        assert_eq!(clean_unit_name("___test___"), "test");
        assert_eq!(
            clean_unit_name("multiple__underscores"),
            "multiple_underscores"
        );
        assert_eq!(clean_unit_name(""), "");
        assert_eq!(clean_unit_name("___"), "");
        assert_eq!(clean_unit_name("bytes.per.second"), "bytes_per_second");
    }

    #[test]
    fn test_unicode_translation_and_units() {
        for strategy in [
            UnderscoreEscapingWithSuffixes,
            UnderscoreEscapingWithoutSuffixes,
            NoUtf8EscapingWithSuffixes,
            NoTranslation,
        ] {
            for (input, escaped) in [
                ("请求", "__"),
                ("中", "key_"),
                ("_foo", "key_foo"),
                ("__foo", "__foo"),
                ("1a", "key_1a"),
                ("", ""),
                ("a中.b", "a__b"),
            ] {
                assert_eq!(
                    translate_label_name(input, strategy),
                    if strategy.should_escape() {
                        escaped
                    } else {
                        input
                    }
                );
            }
            let metric = Metric {
                name: "1请求.x".into(),
                unit: "MiBy/s".into(),
                ..Default::default()
            };
            let name = if strategy.should_escape() {
                "_1_x"
            } else {
                "1请求.x"
            };
            let suffix = if strategy.should_add_suffixes() {
                "_mebibytes_per_second"
            } else {
                ""
            };
            assert_eq!(
                translate_metric_name(&metric, &MetricType::Gauge, strategy),
                format!("{name}{suffix}")
            );
        }
        assert_eq!(ucum_to_openmetrics_unit("1"), "ratios");
        assert_eq!(ucum_to_openmetrics_unit("m/m"), "meters_per_minute");
        assert_eq!(ucum_to_openmetrics_unit("a中...b/mo"), "a_b_per_month");
        assert!(matches!(normalize_label("http_method"), Cow::Borrowed(_)));
    }
}
