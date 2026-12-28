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

use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;

use common_base::secrets::{ExposeSecret, ExposeSecretMut, SecretString};
use either::Either;
use serde::Serialize;
use sqlparser::ast::{Visit, VisitMut, Visitor, VisitorMut};
use table::requests::{REDACTED_OPTION_VALUE, is_credential_option};

use crate::util::OptionValue;

/// Options hashmap.
#[derive(Clone, Debug, Default, Serialize)]
pub struct OptionMap {
    options: BTreeMap<String, OptionValue>,
    #[serde(skip_serializing)]
    secrets: BTreeMap<String, SecretString>,
}

impl OptionMap {
    pub fn new<I: IntoIterator<Item = (String, OptionValue)>>(options: I) -> Self {
        let (secrets, options): (Vec<_>, Vec<_>) = options
            .into_iter()
            .partition(|(k, _)| is_credential_option(k));
        Self {
            options: options.into_iter().collect(),
            secrets: secrets
                .into_iter()
                .filter_map(|(k, v)| {
                    v.as_string()
                        .map(|v| (k, SecretString::new(Box::new(v.to_string()))))
                })
                .collect(),
        }
    }

    pub fn from_filtered_string_map(
        options: &HashMap<String, String>,
        hidden_keys: &[&str],
    ) -> Self {
        Self::from(
            options
                .iter()
                .filter(|(key, _)| !hidden_keys.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone())),
        )
    }

    pub fn insert(&mut self, k: String, v: String) {
        if is_credential_option(&k) {
            self.secrets.insert(k, SecretString::new(Box::new(v)));
        } else {
            self.options.insert(k, v.into());
        }
    }

    pub fn insert_options(&mut self, key: &str, value: OptionValue) {
        if is_credential_option(key) {
            self.secrets.insert(
                key.to_string(),
                SecretString::new(Box::new(value.to_string())),
            );
        } else {
            self.options.insert(key.to_string(), value);
        }
    }

    pub fn get(&self, k: &str) -> Option<&str> {
        if let Some(value) = self.options.get(k) {
            value.as_string()
        } else if let Some(value) = self.secrets.get(k) {
            Some(value.expose_secret())
        } else {
            None
        }
    }

    pub fn value(&self, k: &str) -> Option<&OptionValue> {
        self.options.get(k)
    }

    pub fn is_empty(&self) -> bool {
        self.options.is_empty() && self.secrets.is_empty()
    }

    pub fn len(&self) -> usize {
        self.options.len() + self.secrets.len()
    }

    /// Convert the option map to a string map.
    ///
    /// Notes: Not all values can be converted to a string, refer to [OptionValue::expr_as_string] for more details.
    pub fn to_str_map(&self) -> HashMap<&str, &str> {
        let mut map = HashMap::with_capacity(self.len());
        map.extend(
            self.options
                .iter()
                .filter_map(|(k, v)| v.as_string().map(|v| (k.as_str(), v))),
        );
        map.extend(
            self.secrets
                .iter()
                .map(|(k, v)| (k.as_str(), v.expose_secret().as_str())),
        );
        map
    }

    /// Convert the option map to a string map.
    ///
    /// Notes: Not all values can be converted to a string, refer to [OptionValue::expr_as_string] for more details.
    pub fn into_map(self) -> HashMap<String, String> {
        let mut map = HashMap::with_capacity(self.len());
        map.extend(
            self.options
                .into_iter()
                .filter_map(|(k, v)| v.as_string().map(|v| (k, v.to_string()))),
        );
        map.extend(
            self.secrets
                .into_iter()
                .map(|(k, v)| (k, v.expose_secret().clone())),
        );
        map
    }

    pub fn kv_pairs(&self) -> Vec<String> {
        self.sql_pairs(false).map(|pair| pair.to_string()).collect()
    }

    /// Writes a trailing WITH clause with credential values masked.
    pub(crate) fn write_with_clause(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Non-scalar options are omitted from normal SQL display.
        if self.sql_pairs(false).next().is_none() {
            return Ok(());
        }
        f.write_str(" WITH (")?;
        self.write_sql(f, ", ", "", false)?;
        f.write_str(")")
    }

    /// Streams the same pairs as `kv_pairs`, or all actual values for size validation.
    pub(crate) fn write_sql(
        &self,
        f: &mut dyn std::fmt::Write,
        separator: &str,
        prefix: &str,
        complete: bool,
    ) -> std::fmt::Result {
        for (index, pair) in self.sql_pairs(complete).enumerate() {
            if index > 0 {
                f.write_str(separator)?;
            }
            write!(f, "{prefix}{pair}")?;
        }
        Ok(())
    }

    fn sql_pairs(&self, complete: bool) -> impl Iterator<Item = SqlPair<'_>> {
        let options = self.options.iter().filter_map(move |(key, value)| {
            let value = match value.as_string() {
                Some(value) => Either::Right(value),
                None if complete => Either::Left(value),
                None => return None,
            };
            Some(SqlPair { key, value })
        });
        let secrets = self.secrets.iter().map(move |(key, value)| SqlPair {
            key,
            value: Either::Right(if complete {
                value.expose_secret()
            } else {
                REDACTED_OPTION_VALUE
            }),
        });
        options.chain(secrets)
    }

    pub fn entries(&self) -> impl Iterator<Item = (&str, Either<&OptionValue, &str>)> {
        let options = self
            .options
            .iter()
            .map(|(k, v)| (k.as_str(), Either::Left(v)));
        let secrets = self
            .secrets
            .keys()
            .map(|k| (k.as_str(), Either::Right(REDACTED_OPTION_VALUE)));
        std::iter::chain(options, secrets)
    }
}

struct SqlPair<'a> {
    key: &'a str,
    value: Either<&'a OptionValue, &'a str>,
}

impl std::fmt::Display for SqlPair<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.key.contains('.') {
            write!(f, "'{}'", self.key)?;
        } else {
            f.write_str(self.key)?;
        }
        match self.value {
            Either::Left(value) => write!(f, " = {value}"),
            Either::Right(value) => write!(f, " = '{}'", value.escape_debug()),
        }
    }
}

impl<I: IntoIterator<Item = (String, String)>> From<I> for OptionMap {
    fn from(value: I) -> Self {
        let mut result = OptionMap::default();
        for (k, v) in value {
            result.insert(k, v);
        }
        result
    }
}

impl PartialEq for OptionMap {
    fn eq(&self, other: &Self) -> bool {
        if self.options.ne(&other.options) {
            return false;
        }

        if self.secrets.len() != other.secrets.len() {
            return false;
        }

        self.secrets.iter().all(|(key, value)| {
            other
                .secrets
                .get(key)
                .is_some_and(|v| value.expose_secret() == v.expose_secret())
        })
    }
}

impl Eq for OptionMap {}

impl Visit for OptionMap {
    fn visit<V: Visitor>(&self, visitor: &mut V) -> ControlFlow<V::Break> {
        for (k, v) in &self.options {
            k.visit(visitor)?;
            v.visit(visitor)?;
        }
        for (k, v) in &self.secrets {
            k.visit(visitor)?;
            v.expose_secret().visit(visitor)?;
        }
        ControlFlow::Continue(())
    }
}

impl VisitMut for OptionMap {
    fn visit<V: VisitorMut>(&mut self, visitor: &mut V) -> ControlFlow<V::Break> {
        for v in self.options.values_mut() {
            v.visit(visitor)?;
        }
        for v in self.secrets.values_mut() {
            v.expose_secret_mut().visit(visitor)?;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::statements::OptionMap;

    #[test]
    fn test_format() {
        let mut map = OptionMap::default();
        map.insert("comment".to_string(), "中文comment".to_string());
        assert_eq!("comment = '中文comment'", map.kv_pairs()[0]);

        let mut map = OptionMap::default();
        map.insert("a.b".to_string(), "中文comment".to_string());
        assert_eq!("'a.b' = '中文comment'", map.kv_pairs()[0]);

        let mut map = OptionMap::default();
        map.insert("a.b".to_string(), "中文comment\n".to_string());
        assert_eq!("'a.b' = '中文comment\\n'", map.kv_pairs()[0]);
    }

    #[test]
    fn test_from_filtered_string_map() {
        let map = OptionMap::from_filtered_string_map(
            &HashMap::from([
                ("visible".to_string(), "1".to_string()),
                ("hidden".to_string(), "2".to_string()),
            ]),
            &["hidden"],
        );

        assert_eq!(map.get("visible"), Some("1"));
        assert_eq!(map.get("hidden"), None);
    }

    #[test]
    fn test_connection_option_is_redacted() {
        let mut map = OptionMap::default();
        map.insert(
            "connection".to_string(),
            "mysql://user:secret@127.0.0.1:3306/db".to_string(),
        );
        map.insert("remote_table".to_string(), "sample".to_string());

        let pairs = map.kv_pairs();
        // The connection DSN is masked in SQL formatting.
        assert!(pairs.contains(&"connection = '******'".to_string()));
        // The non-secret key is shown verbatim.
        assert!(pairs.contains(&"remote_table = 'sample'".to_string()));
        // The plaintext is still reachable programmatically (the operator reads it back).
        assert_eq!(
            map.get("connection"),
            Some("mysql://user:secret@127.0.0.1:3306/db")
        );
    }
}
