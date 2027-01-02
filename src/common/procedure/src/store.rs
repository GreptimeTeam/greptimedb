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

use std::collections::{HashMap, HashSet};
use std::fmt;

use common_telemetry::{debug, error, info, warn};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;

use crate::error::{Error, Result, ToJsonSnafu};
pub(crate) use crate::store::state_store::StateStoreRef;
use crate::{ProcedureContext, ProcedureId, SubprocedureRecovery};

pub mod poison_store;
pub mod state_store;
pub mod util;

/// Key prefix of procedure store.
const PROC_PATH: &str = "procedure/";

/// Constructs a path for procedure store.
macro_rules! proc_path {
    ($store: expr, $fmt:expr) => { format!("{}{}", $store.proc_path(), format_args!($fmt)) };
    ($store: expr, $fmt:expr, $($args:tt)*) => { format!("{}{}", $store.proc_path(), format_args!($fmt, $($args)*)) };
}

#[cfg(test)]
pub(crate) use proc_path;

/// Serialized data of a procedure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcedureMessage {
    /// Type name of the procedure. The procedure framework also use the type name to
    /// find a loader to load the procedure.
    pub type_name: String,
    /// The data of the procedure.
    pub data: String,
    /// Parent procedure id.
    pub parent_id: Option<ProcedureId>,
    /// Recovery policy for a child submission, ignored for root procedures.
    #[serde(default, skip_serializing_if = "SubprocedureRecovery::is_discard")]
    pub subprocedure_recovery: SubprocedureRecovery,
    /// Current step.
    pub step: u32,
    /// Errors raised during the procedure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Context associated with the root submission.
    #[serde(default, skip_serializing_if = "ProcedureContext::is_empty")]
    pub context: ProcedureContext,
}

/// A collection of all procedures' messages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcedureMessages {
    /// A map of uncommitted procedures
    pub messages: HashMap<ProcedureId, ProcedureMessage>,
    /// A map of rolling back procedures
    pub rollback_messages: HashMap<ProcedureId, ProcedureMessage>,
    /// A list of finished procedures' ids
    pub finished_ids: Vec<ProcedureId>,
}

/// Procedure storage layer.
pub(crate) struct ProcedureStore {
    proc_path: String,
    store: StateStoreRef,
}

impl ProcedureStore {
    /// Creates a new [ProcedureStore] from specific [StateStoreRef].
    pub(crate) fn new(parent_path: &str, store: StateStoreRef) -> ProcedureStore {
        let proc_path = format!("{}{PROC_PATH}", parent_path);
        info!("The procedure state store path is: {}", &proc_path);
        ProcedureStore { proc_path, store }
    }

    #[inline]
    pub(crate) fn proc_path(&self) -> &str {
        &self.proc_path
    }

    /// Dump the `procedure` to the storage.
    #[cfg(test)]
    pub(crate) async fn store_procedure(
        &self,
        procedure_id: ProcedureId,
        step: u32,
        type_name: String,
        data: String,
        parent_id: Option<ProcedureId>,
    ) -> Result<()> {
        self.store_procedure_with_context(
            procedure_id,
            step,
            type_name,
            data,
            parent_id,
            ProcedureContext::default(),
        )
        .await
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) async fn store_procedure_with_context(
        &self,
        procedure_id: ProcedureId,
        step: u32,
        type_name: String,
        data: String,
        parent_id: Option<ProcedureId>,
        context: ProcedureContext,
    ) -> Result<()> {
        let message = ProcedureMessage {
            type_name,
            data,
            parent_id,
            subprocedure_recovery: SubprocedureRecovery::Discard,
            step,
            error: None,
            context,
        };
        self.store_procedure_message(procedure_id, &message).await
    }

    /// Persists a procedure checkpoint with its recovery policy and submission context.
    pub(crate) async fn store_procedure_message(
        &self,
        procedure_id: ProcedureId,
        message: &ProcedureMessage,
    ) -> Result<()> {
        let key = ParsedKey {
            prefix: &self.proc_path,
            procedure_id,
            step: message.step,
            key_type: KeyType::Step,
        }
        .to_string();
        let value = serde_json::to_string(&message).context(ToJsonSnafu)?;

        self.store.put(&key, value.into_bytes()).await?;

        Ok(())
    }

    /// Write commit flag to the storage.
    pub(crate) async fn commit_procedure(
        &self,
        procedure_id: ProcedureId,
        step: u32,
    ) -> Result<()> {
        let key = ParsedKey {
            prefix: &self.proc_path,
            procedure_id,
            step,
            key_type: KeyType::Commit,
        }
        .to_string();
        self.store.put(&key, Vec::new()).await?;

        Ok(())
    }

    /// Write rollback flag to the storage.
    pub(crate) async fn rollback_procedure(
        &self,
        procedure_id: ProcedureId,
        message: ProcedureMessage,
    ) -> Result<()> {
        let key = ParsedKey {
            prefix: &self.proc_path,
            procedure_id,
            step: message.step,
            key_type: KeyType::Rollback,
        }
        .to_string();

        self.store
            .put(&key, serde_json::to_vec(&message).context(ToJsonSnafu)?)
            .await?;

        Ok(())
    }

    /// Deletes known checkpoints and returns whether the entire directory was cleaned.
    pub(crate) async fn delete_procedure(&self, procedure_id: ProcedureId) -> Result<bool> {
        let path = proc_path!(self, "{procedure_id}/");
        // TODO(yingwen): We can optimize this to avoid reading the value.
        let mut key_values = self.store.walk_top_down(&path).await?;
        // 8 should be enough for most procedures.
        let mut step_keys = Vec::with_capacity(8);
        let mut finish_keys = Vec::new();
        let mut complete = true;
        while let Some(item) = key_values.next().await {
            let (key, keys) = match item {
                Ok((key_set, _)) => (key_set.key().to_owned(), key_set.keys()),
                Err(Error::CorruptCheckpoint { key, keys, .. }) => (key, keys),
                Err(error) => return Err(error),
            };
            let Some(curr_key) = ParsedKey::parse_str(&self.proc_path, &key) else {
                warn!("Unknown key while deleting procedures, key: {}", key);
                complete = false;
                continue;
            };
            if curr_key.key_type == KeyType::Step {
                step_keys.extend(keys);
            } else {
                // .commit or .rollback
                finish_keys.extend(keys);
            }
        }

        debug!(
            "Delete keys for procedure {}, step_keys: {:?}, finish_keys: {:?}",
            procedure_id, step_keys, finish_keys
        );
        // We delete all step keys first.
        self.store.batch_delete(step_keys.as_slice()).await?;
        // The finish marker prevents replay if deleting a step fails.
        self.store.batch_delete(finish_keys.as_slice()).await?;
        // A directory delete on a KV store removes only the exact key.
        if complete {
            self.store.delete(&path).await?;
        }

        Ok(complete)
    }

    /// Load procedures from the storage.
    pub(crate) async fn load_messages(&self) -> Result<ProcedureMessages> {
        self.load_messages_inner(None).await
    }

    /// Returns the messages and all owners observed during the same recovery scan.
    pub(crate) async fn load_messages_for_recovery(
        &self,
    ) -> Result<(ProcedureMessages, HashSet<ProcedureId>)> {
        let mut ids = HashSet::new();
        let messages = self.load_messages_inner(Some(&mut ids)).await?;
        Ok((messages, ids))
    }

    async fn load_messages_inner(
        &self,
        mut procedure_ids: Option<&mut HashSet<ProcedureId>>,
    ) -> Result<ProcedureMessages> {
        // Keep one usable checkpoint per procedure even if keys arrive out of order.
        let mut latest = HashMap::new();
        let mut damaged = HashMap::<ProcedureId, ParsedKey>::new();
        let mut stream = self.store.walk_top_down(&self.proc_path).await?;
        while let Some(item) = stream.next().await {
            let (key, value) = match item {
                Ok((key, value)) => (key.key().to_owned(), Ok(value)),
                Err(Error::CorruptCheckpoint { key, reason, .. }) => (key, Err(reason)),
                Err(error) => return Err(error),
            };
            let Some(parsed) = ParsedKey::parse_str(&self.proc_path, &key) else {
                // An unrecognized entry may still belong to this procedure.
                if let Some(ids) = &mut procedure_ids
                    && let Some(path) = key.strip_prefix(&self.proc_path)
                    && let Some((id, _)) = path.split_once('/')
                    && let Ok(id) = ProcedureId::parse_str(id)
                {
                    ids.insert(id);
                }
                warn!("Unknown key while loading procedures, key: {}", key);
                continue;
            };
            let id = parsed.procedure_id;
            let message = value.and_then(|value| match parsed.key_type {
                KeyType::Commit => Ok(None),
                _ => serde_json::from_slice::<ProcedureMessage>(&value)
                    .map(Some)
                    .map_err(|e| e.to_string()),
            });
            match message {
                Ok(message) => {
                    let rank = (parsed.step, parsed.key_type);
                    if latest.get(&id).is_none_or(|(old, _)| *old < rank) {
                        latest.insert(id, (rank, message));
                    }
                }
                Err(reason) => {
                    error!(
                        "Unreadable procedure checkpoint, procedure_id: {id}, key: {key}, reason: {reason}"
                    );
                    if damaged
                        .get(&id)
                        .is_none_or(|old| (old.step, old.key_type) < (parsed.step, parsed.key_type))
                    {
                        damaged.insert(id, parsed);
                    }
                }
            }
        }

        // Unreadable checkpoints are skipped below, but their owners still block repair.
        if let Some(ids) = procedure_ids {
            ids.extend(latest.keys().chain(damaged.keys()).copied());
        }

        let mut messages = HashMap::new();
        let mut rollback_messages = HashMap::new();
        let mut finished_ids = Vec::new();
        for (id, ((step, kind), message)) in latest {
            let bad = damaged.remove(&id);
            let Some(mut message) = message else {
                finished_ids.push(id);
                continue;
            };
            if let Some(bad) = bad.filter(|bad| (bad.step, bad.key_type) > (step, kind)) {
                let Some(next) = bad.step.checked_add(1) else {
                    error!("Cannot allocate a checkpoint after {bad}, skipping procedure {id}");
                    continue;
                };
                warn!(
                    "Recovering procedure {id} from {step}.{kind:?} after unreadable checkpoint {bad}; next checkpoint: {next}"
                );
                // The payload is from the good checkpoint. The runner's write cursor
                // must advance past every damaged checkpoint.
                message.step = next;
            }
            // Replay the last readable state. An incomplete rollback write cannot
            // authorize compensation: the runner persists it before calling rollback().
            // Re-executing an earlier forward step relies on Procedure::execute being idempotent.
            match kind {
                KeyType::Step => {
                    messages.insert(id, message);
                }
                KeyType::Rollback => {
                    rollback_messages.insert(id, message);
                }
                KeyType::Commit => unreachable!(),
            }
        }
        Ok(ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        })
    }
}

/// Suffix type of the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum KeyType {
    Step,
    Rollback,
    Commit,
}

impl KeyType {
    fn as_str(&self) -> &'static str {
        match self {
            KeyType::Step => "step",
            KeyType::Commit => "commit",
            KeyType::Rollback => "rollback",
        }
    }

    fn from_str(s: &str) -> Option<KeyType> {
        match s {
            "step" => Some(KeyType::Step),
            "commit" => Some(KeyType::Commit),
            "rollback" => Some(KeyType::Rollback),
            _ => None,
        }
    }
}

/// Key to refer the procedure in the [ProcedureStore].
#[derive(Debug, PartialEq, Eq)]
struct ParsedKey<'a> {
    prefix: &'a str,
    procedure_id: ProcedureId,
    step: u32,
    key_type: KeyType,
}

impl fmt::Display for ParsedKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}{}/{:010}.{}",
            self.prefix,
            self.procedure_id,
            self.step,
            self.key_type.as_str(),
        )
    }
}

impl<'a> ParsedKey<'a> {
    /// Recognizes a segment's checkpoint parent without knowing the store's root prefix.
    fn checkpoint_base_of_segment(key: &str) -> Option<&str> {
        let (parent, _) = key.rsplit_once('/')?;
        ParsedKey::parse_str("", parent).map(|_| parent)
    }

    /// Try to parse the key from specific `input`.
    fn parse_str(prefix: &'a str, input: &str) -> Option<ParsedKey<'a>> {
        let input = input.strip_prefix(prefix)?;
        let mut iter = input.rsplit('/');
        let name = iter.next()?;
        let id_str = iter.next()?;

        let procedure_id = ProcedureId::parse_str(id_str).ok()?;

        let mut parts = name.split('.');
        let step_str = parts.next()?;
        let suffix = parts.next()?;
        let key_type = KeyType::from_str(suffix)?;
        let step = step_str.parse().ok()?;

        Some(ParsedKey {
            prefix,
            procedure_id,
            step,
            key_type,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::ObjectStore;

    use crate::BoxedProcedure;
    use crate::procedure::PoisonKeys;
    use crate::store::state_store::ObjectStateStore;

    impl ProcedureStore {
        pub(crate) fn from_object_store(store: ObjectStore) -> ProcedureStore {
            let state_store = ObjectStateStore::new(store);

            ProcedureStore::new("data/", Arc::new(state_store))
        }
    }

    use async_trait::async_trait;
    use common_event_recorder::{PersistentEventContext, TriggerReason};
    use common_test_util::temp_dir::{TempDir, create_temp_dir};
    use object_store::services::Fs as Builder;

    use super::*;
    use crate::{Context, LockKey, Procedure, Status};

    fn procedure_store_for_test(dir: &TempDir) -> ProcedureStore {
        let store_dir = dir.path().to_str().unwrap();
        let builder = Builder::default().root(store_dir);
        let object_store = ObjectStore::new(builder).unwrap();

        ProcedureStore::from_object_store(object_store)
    }

    #[test]
    fn test_parsed_key() {
        let dir = create_temp_dir("store_procedure");
        let store = procedure_store_for_test(&dir);

        let procedure_id = ProcedureId::random();
        let key = ParsedKey {
            prefix: &store.proc_path,
            procedure_id,
            step: 2,
            key_type: KeyType::Step,
        };
        assert_eq!(
            proc_path!(store, "{procedure_id}/0000000002.step"),
            key.to_string()
        );
        assert_eq!(
            key,
            ParsedKey::parse_str(&store.proc_path, &key.to_string()).unwrap()
        );

        let key = ParsedKey {
            prefix: &store.proc_path,
            procedure_id,
            step: 2,
            key_type: KeyType::Commit,
        };
        assert_eq!(
            proc_path!(store, "{procedure_id}/0000000002.commit"),
            key.to_string()
        );
        assert_eq!(
            key,
            ParsedKey::parse_str(&store.proc_path, &key.to_string()).unwrap()
        );

        let key = ParsedKey {
            prefix: &store.proc_path,
            procedure_id,
            step: 2,
            key_type: KeyType::Rollback,
        };
        assert_eq!(
            proc_path!(store, "{procedure_id}/0000000002.rollback"),
            key.to_string()
        );
        assert_eq!(
            key,
            ParsedKey::parse_str(&store.proc_path, &key.to_string()).unwrap()
        );
    }

    #[test]
    fn test_parse_invalid_key() {
        let dir = create_temp_dir("store_procedure");
        let store = procedure_store_for_test(&dir);

        assert!(ParsedKey::parse_str(&store.proc_path, "").is_none());
        assert!(ParsedKey::parse_str(&store.proc_path, "invalidprefix").is_none());
        assert!(ParsedKey::parse_str(&store.proc_path, "procedu/0000000003.step").is_none());
        assert!(ParsedKey::parse_str(&store.proc_path, "procedure-0000000003.step").is_none());

        let procedure_id = ProcedureId::random();
        let input = proc_path!(store, "{procedure_id}");
        assert!(ParsedKey::parse_str(&store.proc_path, &input).is_none());

        let input = proc_path!(store, "{procedure_id}");
        assert!(ParsedKey::parse_str(&store.proc_path, &input).is_none());

        let input = proc_path!(store, "{procedure_id}/0000000003");
        assert!(ParsedKey::parse_str(&store.proc_path, &input).is_none());

        let input = proc_path!(store, "{procedure_id}/0000000003.");
        assert!(ParsedKey::parse_str(&store.proc_path, &input).is_none());

        let input = proc_path!(store, "{procedure_id}/0000000003.other");
        assert!(ParsedKey::parse_str(&store.proc_path, &input).is_none());

        assert!(ParsedKey::parse_str(&store.proc_path, "12345/0000000003.step").is_none());

        let input = proc_path!(store, "{procedure_id}-0000000003.commit");
        assert!(ParsedKey::parse_str(&store.proc_path, &input).is_none());
    }

    #[test]
    fn test_procedure_message() {
        let mut message = ProcedureMessage {
            type_name: "TestMessage".to_string(),
            data: "no parent id".to_string(),
            parent_id: None,
            subprocedure_recovery: SubprocedureRecovery::Discard,
            step: 4,
            error: None,
            context: ProcedureContext::default(),
        };

        let json = serde_json::to_string(&message).unwrap();
        assert_eq!(
            json,
            r#"{"type_name":"TestMessage","data":"no parent id","parent_id":null,"step":4}"#
        );

        let procedure_id = ProcedureId::parse_str("9f805a1f-05f7-490c-9f91-bd56e3cc54c1").unwrap();
        message.parent_id = Some(procedure_id);
        let json = serde_json::to_string(&message).unwrap();
        assert_eq!(
            json,
            r#"{"type_name":"TestMessage","data":"no parent id","parent_id":"9f805a1f-05f7-490c-9f91-bd56e3cc54c1","step":4}"#
        );

        message.context = ProcedureContext::from_event_context(PersistentEventContext::new(
            TriggerReason::AutoRebalance,
        ));
        let json = serde_json::to_string(&message).unwrap();
        assert_eq!(
            json,
            r#"{"type_name":"TestMessage","data":"no parent id","parent_id":"9f805a1f-05f7-490c-9f91-bd56e3cc54c1","step":4,"context":{"event_context":{"reason":"auto_rebalance"}}}"#
        );

        message.context.actor = Some("alice".to_string());
        let json = serde_json::to_string(&message).unwrap();
        assert!(json.contains(r#""actor":"alice""#));
        assert_eq!(
            serde_json::from_str::<ProcedureMessage>(&json).unwrap(),
            message
        );

        let legacy: ProcedureMessage = serde_json::from_str(
            r#"{"type_name":"TestMessage","data":"legacy","parent_id":null,"step":1}"#,
        )
        .unwrap();
        assert_eq!(legacy.context, ProcedureContext::default());
    }

    #[test]
    fn test_subprocedure_recovery_serialization() {
        let legacy = r#"{"type_name":"TestMessage","data":"checkpoint","parent_id":null,"step":4}"#;
        let mut message: ProcedureMessage = serde_json::from_str(legacy).unwrap();
        assert_eq!(message.subprocedure_recovery, SubprocedureRecovery::Discard);
        assert_eq!(serde_json::to_string(&message).unwrap(), legacy);
        message.subprocedure_recovery = SubprocedureRecovery::Detach;
        let json = serde_json::to_string(&message).unwrap();
        assert_eq!(
            serde_json::from_str::<ProcedureMessage>(&json).unwrap(),
            message
        );
    }

    struct MockProcedure {
        data: String,
    }

    impl MockProcedure {
        fn new(data: impl Into<String>) -> MockProcedure {
            MockProcedure { data: data.into() }
        }
    }

    #[async_trait]
    impl Procedure for MockProcedure {
        fn type_name(&self) -> &str {
            "MockProcedure"
        }

        async fn execute(&mut self, _ctx: &Context) -> Result<Status> {
            unimplemented!()
        }

        fn dump(&self) -> Result<String> {
            Ok(self.data.clone())
        }

        fn lock_key(&self) -> LockKey {
            LockKey::default()
        }

        fn poison_keys(&self) -> PoisonKeys {
            PoisonKeys::default()
        }
    }

    #[tokio::test]
    async fn test_store_procedure() {
        let dir = create_temp_dir("store_procedure");
        let store = procedure_store_for_test(&dir);

        let procedure_id = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("test store procedure"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 0, type_name, data, None)
            .await
            .unwrap();

        let ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        } = store.load_messages().await.unwrap();
        assert_eq!(1, messages.len());
        assert!(rollback_messages.is_empty());
        assert!(finished_ids.is_empty());
        let msg = messages.get(&procedure_id).unwrap();
        let expect = ProcedureMessage {
            type_name: "MockProcedure".to_string(),
            data: "test store procedure".to_string(),
            parent_id: None,
            subprocedure_recovery: SubprocedureRecovery::Discard,
            step: 0,
            error: None,
            context: ProcedureContext::default(),
        };
        assert_eq!(expect, *msg);
    }

    #[tokio::test]
    async fn test_commit_procedure() {
        let dir = create_temp_dir("commit_procedure");
        let store = procedure_store_for_test(&dir);

        let procedure_id = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("test store procedure"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 0, type_name, data, None)
            .await
            .unwrap();
        store.commit_procedure(procedure_id, 1).await.unwrap();

        let ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        } = store.load_messages().await.unwrap();
        assert!(messages.is_empty());
        assert!(rollback_messages.is_empty());
        assert_eq!(&[procedure_id], &finished_ids[..]);
    }

    #[tokio::test]
    async fn test_rollback_procedure() {
        let dir = create_temp_dir("rollback_procedure");
        let store = procedure_store_for_test(&dir);

        let procedure_id = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("test store procedure"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 0, type_name.clone(), data.clone(), None)
            .await
            .unwrap();
        let message = ProcedureMessage {
            type_name,
            data,
            parent_id: None,
            subprocedure_recovery: SubprocedureRecovery::Discard,
            step: 1,
            error: None,
            context: ProcedureContext::default(),
        };
        store
            .rollback_procedure(procedure_id, message)
            .await
            .unwrap();

        let ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        } = store.load_messages().await.unwrap();
        assert!(messages.is_empty());
        assert_eq!(1, rollback_messages.len());
        assert!(finished_ids.is_empty());
        assert!(rollback_messages.contains_key(&procedure_id));
    }

    #[tokio::test]
    async fn test_delete_procedure() {
        let dir = create_temp_dir("delete_procedure");
        let store = procedure_store_for_test(&dir);

        let procedure_id = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("test store procedure"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 0, type_name, data, None)
            .await
            .unwrap();
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 1, type_name, data, None)
            .await
            .unwrap();

        assert!(store.delete_procedure(procedure_id).await.unwrap());

        let ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        } = store.load_messages().await.unwrap();
        assert!(messages.is_empty());
        assert!(rollback_messages.is_empty());
        assert!(finished_ids.is_empty());
    }

    #[tokio::test]
    async fn test_delete_committed_procedure() {
        let dir = create_temp_dir("delete_committed");
        let store = procedure_store_for_test(&dir);

        let procedure_id = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("test store procedure"));

        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 0, type_name, data, None)
            .await
            .unwrap();

        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(procedure_id, 1, type_name, data, None)
            .await
            .unwrap();
        store.commit_procedure(procedure_id, 2).await.unwrap();

        assert!(store.delete_procedure(procedure_id).await.unwrap());

        let ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        } = store.load_messages().await.unwrap();
        assert!(messages.is_empty());
        assert!(rollback_messages.is_empty());
        assert!(finished_ids.is_empty());
    }

    #[tokio::test]
    async fn test_recover_last_complete_checkpoint() {
        let dir = create_temp_dir("recover_checkpoint");
        let store = procedure_store_for_test(&dir);
        for kind in [KeyType::Step, KeyType::Rollback] {
            let id = ProcedureId::random();
            let message = ProcedureMessage {
                type_name: "mock".into(),
                data: "step seven".into(),
                parent_id: None,
                subprocedure_recovery: SubprocedureRecovery::Discard,
                step: 7,
                error: None,
                context: Default::default(),
            };
            if kind == KeyType::Rollback {
                store.rollback_procedure(id, message.clone()).await.unwrap();
            } else {
                store.store_procedure_message(id, &message).await.unwrap();
            }
            for key in ["0000000008.step", "0000000009.rollback"] {
                store
                    .store
                    .put(&proc_path!(store, "{id}/{key}"), vec![b'{'])
                    .await
                    .unwrap();
            }
            let loaded = store.load_messages().await.unwrap();
            let recovered = if kind == KeyType::Rollback {
                &loaded.rollback_messages[&id]
            } else {
                &loaded.messages[&id]
            };
            assert_eq!(
                recovered,
                &ProcedureMessage {
                    step: 10,
                    ..message
                }
            );
            store.commit_procedure(id, recovered.step).await.unwrap();
            assert!(
                store
                    .load_messages()
                    .await
                    .unwrap()
                    .finished_ids
                    .contains(&id)
            );
            store.delete_procedure(id).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_load_messages() {
        let dir = create_temp_dir("load_messages");
        let store = procedure_store_for_test(&dir);

        // store 3 steps
        let id0 = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("id0-0"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(id0, 0, type_name, data, None)
            .await
            .unwrap();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("id0-1"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(id0, 1, type_name, data, None)
            .await
            .unwrap();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("id0-2"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(id0, 2, type_name, data, None)
            .await
            .unwrap();

        // store 2 steps and then commit
        let id1 = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("id1-0"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(id1, 0, type_name, data, None)
            .await
            .unwrap();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("id1-1"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(id1, 1, type_name, data, None)
            .await
            .unwrap();
        store.commit_procedure(id1, 2).await.unwrap();

        // store 1 step
        let id2 = ProcedureId::random();
        let procedure: BoxedProcedure = Box::new(MockProcedure::new("id2-0"));
        let type_name = procedure.type_name().to_string();
        let data = procedure.dump().unwrap();
        store
            .store_procedure(id2, 0, type_name, data, None)
            .await
            .unwrap();

        let ProcedureMessages {
            messages,
            rollback_messages,
            finished_ids,
        } = store.load_messages().await.unwrap();
        assert_eq!(2, messages.len());
        assert!(rollback_messages.is_empty());
        assert_eq!(1, finished_ids.len());

        let msg = messages.get(&id0).unwrap();
        assert_eq!("id0-2", msg.data);
        let msg = messages.get(&id2).unwrap();
        assert_eq!("id2-0", msg.data);
    }
}
