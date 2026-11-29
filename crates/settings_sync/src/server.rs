use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use client::Client;
use cloud_api_client::{
    ClientApiError, GetSyncedSettingsResponse, GetSyncedSettingsRevisionResponse,
    JoinSyncedSettingsGroupBody, ListSyncedSettingsHistoryResponse, SyncedSettingsErasureScope,
    SyncedSettingsHost, UpdateSyncedSettingsBody, UpdateSyncedSettingsHostBody,
    UpdateSyncedSettingsResult,
};
use futures::stream::BoxStream;
use http_client::StatusCode;
use serde::Deserialize;

#[cfg(test)]
pub use fake::{FAKE_ACCOUNT_ID, FakeRequest};
#[cfg(any(test, feature = "test-support"))]
pub use fake::{FakeSettingsSyncBackend, FakeSettingsSyncServer};

#[derive(Debug, thiserror::Error)]
#[error("Zed Cloud does not serve settings sync for this account")]
pub struct SyncNotImplementedError;

#[async_trait]
pub trait SettingsSyncServer: Send + Sync {
    fn account_id(&self) -> Option<u32>;
    fn system_id(&self) -> Option<String>;
    fn is_websocket_connected(&self) -> bool {
        true
    }
    fn websocket_status_updates(&self) -> Option<BoxStream<'static, bool>> {
        None
    }
    async fn fetch(
        &self,
        account_id: u32,
        kind: &str,
        check_version: Option<u64>,
    ) -> Result<GetSyncedSettingsResponse>;
    async fn push(
        &self,
        account_id: u32,
        body: UpdateSyncedSettingsBody,
    ) -> Result<UpdateSyncedSettingsResult>;
    async fn list_hosts(&self, account_id: u32) -> Result<Vec<SyncedSettingsHost>>;
    async fn join_group(
        &self,
        account_id: u32,
        body: JoinSyncedSettingsGroupBody,
    ) -> Result<SyncedSettingsHost>;
    async fn update_host(
        &self,
        account_id: u32,
        host_system_id: &str,
        body: UpdateSyncedSettingsHostBody,
    ) -> Result<SyncedSettingsHost>;
    async fn delete_host(
        &self,
        account_id: u32,
        host_system_id: &str,
        expected_device_id: &str,
        expected_current_group_id: &str,
    ) -> Result<()>;
    async fn list_history(
        &self,
        account_id: u32,
        kind: &str,
        limit: u32,
    ) -> Result<ListSyncedSettingsHistoryResponse>;
    async fn get_revision(
        &self,
        account_id: u32,
        kind: &str,
        version: u64,
    ) -> Result<GetSyncedSettingsRevisionResponse>;
    async fn erase(
        &self,
        account_id: u32,
        scope: SyncedSettingsErasureScope,
        expected_group_id: Option<&str>,
        expected_device_id: Option<&str>,
    ) -> Result<()>;

    fn is_ready(&self) -> bool {
        self.account_id().is_some() && self.system_id().is_some()
    }
}

pub struct CloudSettingsSyncServer {
    client: Arc<Client>,
}

impl CloudSettingsSyncServer {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SettingsSyncServer for CloudSettingsSyncServer {
    fn account_id(&self) -> Option<u32> {
        self.client.cloud_client().user_id()
    }

    fn system_id(&self) -> Option<String> {
        self.client
            .telemetry()
            .system_id()
            .as_deref()
            .map(ToString::to_string)
    }

    fn is_websocket_connected(&self) -> bool {
        self.client.is_cloud_websocket_connected()
    }

    fn websocket_status_updates(&self) -> Option<BoxStream<'static, bool>> {
        Some(Box::pin(self.client.cloud_websocket_connected()))
    }

    async fn fetch(
        &self,
        account_id: u32,
        kind: &str,
        check_version: Option<u64>,
    ) -> Result<GetSyncedSettingsResponse> {
        self.client
            .cloud_client()
            .get_synced_settings(account_id, self.system_id(), kind, check_version)
            .await
            .map_err(map_server_error)
    }

    async fn push(
        &self,
        account_id: u32,
        body: UpdateSyncedSettingsBody,
    ) -> Result<UpdateSyncedSettingsResult> {
        self.client
            .cloud_client()
            .update_synced_settings(account_id, self.system_id(), body)
            .await
            .map_err(map_push_error)
    }

    async fn list_hosts(&self, account_id: u32) -> Result<Vec<SyncedSettingsHost>> {
        let response = self
            .client
            .cloud_client()
            .list_synced_settings_hosts(account_id, self.system_id())
            .await
            .map_err(map_server_error)?;
        Ok(response.hosts)
    }

    async fn join_group(
        &self,
        account_id: u32,
        body: JoinSyncedSettingsGroupBody,
    ) -> Result<SyncedSettingsHost> {
        self.client
            .cloud_client()
            .join_synced_settings_group(account_id, self.system_id(), body)
            .await
            .map_err(map_server_error)
    }

    async fn update_host(
        &self,
        account_id: u32,
        host_system_id: &str,
        body: UpdateSyncedSettingsHostBody,
    ) -> Result<SyncedSettingsHost> {
        self.client
            .cloud_client()
            .update_synced_settings_host(account_id, self.system_id(), host_system_id, body)
            .await
            .map_err(map_server_error)
    }

    async fn delete_host(
        &self,
        account_id: u32,
        host_system_id: &str,
        expected_device_id: &str,
        expected_current_group_id: &str,
    ) -> Result<()> {
        self.client
            .cloud_client()
            .delete_synced_settings_host(
                account_id,
                self.system_id(),
                host_system_id,
                expected_device_id,
                expected_current_group_id,
            )
            .await
            .map_err(map_server_error)
    }

    async fn list_history(
        &self,
        account_id: u32,
        kind: &str,
        limit: u32,
    ) -> Result<ListSyncedSettingsHistoryResponse> {
        self.client
            .cloud_client()
            .list_synced_settings_history(account_id, self.system_id(), kind, limit)
            .await
            .map_err(map_server_error)
    }

    async fn get_revision(
        &self,
        account_id: u32,
        kind: &str,
        version: u64,
    ) -> Result<GetSyncedSettingsRevisionResponse> {
        self.client
            .cloud_client()
            .get_synced_settings_revision(account_id, self.system_id(), kind, version)
            .await
            .map_err(map_server_error)
    }

    async fn erase(
        &self,
        account_id: u32,
        scope: SyncedSettingsErasureScope,
        expected_group_id: Option<&str>,
        expected_device_id: Option<&str>,
    ) -> Result<()> {
        match self
            .client
            .cloud_client()
            .erase_synced_settings(
                account_id,
                self.system_id(),
                scope,
                expected_group_id,
                expected_device_id,
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(ClientApiError::ServerError { status, .. }) if status == StatusCode::CONFLICT => {
                Err(anyhow::anyhow!(
                    "this device moved to another sync group, review the sync status and try again"
                ))
            }
            Err(error) => Err(map_server_error(error)),
        }
    }
}

pub(crate) fn map_server_error(error: ClientApiError) -> anyhow::Error {
    let ClientApiError::ServerError { status, body, .. } = &error else {
        return anyhow::Error::from(error);
    };
    if *status == StatusCode::NOT_IMPLEMENTED {
        return anyhow::Error::new(SyncNotImplementedError);
    }
    match serde_json::from_str::<ServerErrorResponse>(body) {
        Ok(response) => {
            anyhow::Error::from(error).context(response.message.trim_end_matches('.').to_string())
        }
        Err(_) if *status == StatusCode::NOT_FOUND => anyhow::Error::new(SyncNotImplementedError),
        Err(_) => anyhow::Error::from(error),
    }
}

pub(crate) fn map_push_error(error: ClientApiError) -> anyhow::Error {
    match &error {
        ClientApiError::ServerError { status, body, .. }
            if *status == StatusCode::PAYLOAD_TOO_LARGE
                && serde_json::from_str::<ServerErrorResponse>(body).is_err() =>
        {
            anyhow::Error::from(error).context("the synced settings are too large for the cloud")
        }
        _ => map_server_error(error),
    }
}

#[derive(Deserialize)]
struct ServerErrorResponse {
    message: String,
}

#[cfg(any(test, feature = "test-support"))]
mod fake {
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use anyhow::anyhow;
    use cloud_api_client::{
        CheckedVersionStatus, SyncedSettings, SyncedSettingsGroupTarget, SyncedSettingsRevision,
        SyncedSettingsRevisionSummary, Timestamp, UpdateSyncedSettingsResponse,
    };
    use futures::channel::{mpsc, oneshot};
    use parking_lot::Mutex;
    use serde_json::Value;

    use super::*;

    pub const FAKE_ACCOUNT_ID: u32 = 1;
    const MAX_FAKE_REVISIONS: usize = 50;

    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    pub enum FakeRequest {
        Fetch,
        Push,
        ListHosts,
        EraseOrJoin,
        History,
    }

    #[derive(Default)]
    pub struct FakeSettingsSyncBackend {
        state: Mutex<BackendState>,
    }

    impl FakeSettingsSyncBackend {
        pub fn list_history_calls(&self) -> usize {
            self.state.lock().list_history_calls
        }
    }

    pub struct FakeSettingsSyncServer {
        backend: Arc<FakeSettingsSyncBackend>,
        system_id: String,
        account_id: Mutex<Option<u32>>,
        websocket_connected: Mutex<bool>,
        websocket_status_senders: Mutex<Vec<mpsc::UnboundedSender<bool>>>,
    }

    impl FakeSettingsSyncServer {
        pub fn new() -> Arc<Self> {
            Self::in_group(Arc::new(FakeSettingsSyncBackend::default()), "fake-group")
        }

        pub fn in_group(backend: Arc<FakeSettingsSyncBackend>, group_id: &str) -> Arc<Self> {
            Self::with_group(backend, Some(group_id))
        }

        pub fn unregistered(backend: Arc<FakeSettingsSyncBackend>) -> Arc<Self> {
            Self::with_group(backend, None)
        }

        pub fn group_id(&self) -> Option<String> {
            self.host().map(|host| host.group_id)
        }

        pub fn device_id(&self) -> Option<String> {
            self.host().map(|host| host.id)
        }

        pub fn doc(&self) -> Option<SyncedSettings> {
            let group_id = self.group_id()?;
            self.backend.state.lock().docs.get(&group_id).cloned()
        }

        pub fn set_doc(&self, doc: SyncedSettings) {
            self.set_doc_in(&self.require_group_id(), doc);
        }

        pub fn set_doc_in(&self, group_id: &str, doc: SyncedSettings) {
            self.backend.state.lock().store_head(group_id, doc, None);
        }

        pub fn push_remote_doc(&self, doc: Value) {
            let group_id = self.require_group_id();
            let mut state = self.backend.state.lock();
            let previous = state
                .docs
                .get(&group_id)
                .cloned()
                .expect("the fake group has no document yet");
            let next = SyncedSettings {
                version: previous.version + 1,
                doc,
                provenance: BTreeMap::new(),
                ..previous
            };
            state.store_head(&group_id, next, Some(uuid::Uuid::new_v4().to_string()));
        }

        pub fn set_websocket_connected(&self, connected: bool) {
            *self.websocket_connected.lock() = connected;
            self.websocket_status_senders
                .lock()
                .retain(|sender| sender.unbounded_send(connected).is_ok());
        }

        pub fn set_revision(&self, revision: SyncedSettingsRevision) {
            let group_id = self.require_group_id();
            let mut state = self.backend.state.lock();
            let revisions = state.revisions.entry(group_id).or_default();
            revisions.retain(|entry| entry.revision.version != revision.version);
            revisions.push(StoredRevision {
                revision,
                operation_id: None,
            });
        }

        pub fn prune_revisions_before(&self, min_version: u64) {
            let group_id = self.require_group_id();
            if let Some(revisions) = self.backend.state.lock().revisions.get_mut(&group_id) {
                revisions.retain(|entry| entry.revision.version >= min_version);
            }
        }

        pub fn set_account(&self, account_id: Option<u32>, group_id: Option<&str>) {
            *self.account_id.lock() = account_id;
            let Some(account_id) = account_id else {
                return;
            };
            let mut state = self.backend.state.lock();
            match group_id {
                Some(group_id) => {
                    if let Some(host) = state.host_mut(account_id, &self.system_id) {
                        host.group_id = String::from(group_id);
                    } else {
                        state.add_host(account_id, &self.system_id, &self.system_id, group_id);
                    }
                }
                None => {
                    if let Some(hosts) = state.hosts.get_mut(&account_id) {
                        hosts.retain(|host| host.system_id != self.system_id);
                    }
                }
            }
        }

        pub fn fetch_count(&self) -> usize {
            self.backend.state.lock().fetch_count
        }

        pub fn push_count(&self) -> usize {
            self.backend.state.lock().push_count
        }

        pub fn push_operation_ids(&self) -> Vec<String> {
            self.backend.state.lock().push_operation_ids.clone()
        }

        pub fn list_history_calls(&self) -> usize {
            self.backend.list_history_calls()
        }

        pub fn queue_racing_doc(&self, doc: SyncedSettings) {
            let group_id = self.require_group_id();
            self.backend.state.lock().racing_docs.insert(group_id, doc);
        }

        pub fn other_devices_win_the_next_pushes(&self, count: usize) {
            self.backend.state.lock().racing_pushes = count;
        }

        pub fn answer_busy_to_pushes(&self, count: usize) {
            self.backend.state.lock().busy_pushes = count;
        }

        pub fn set_unimplemented(&self, unimplemented: bool) {
            self.backend.state.lock().unimplemented = unimplemented;
        }

        pub fn set_fetch_failure(&self, status: Option<StatusCode>) {
            self.backend.state.lock().fetch_failure = status;
        }

        pub fn set_push_failure(&self, status: Option<StatusCode>) {
            self.backend.state.lock().push_failure = status;
        }

        pub fn set_push_connection_failure(&self, fail: bool) {
            self.backend.state.lock().push_connection_failure = fail;
        }

        pub fn lose_next_push_response(&self) {
            self.backend.state.lock().lose_next_push_response = true;
        }

        pub fn gate_next(&self, request: FakeRequest) -> oneshot::Sender<()> {
            let (tx, rx) = oneshot::channel();
            self.backend.state.lock().gates.insert(request, rx);
            tx
        }

        fn host(&self) -> Option<SyncedSettingsHost> {
            let account_id = (*self.account_id.lock())?;
            self.backend
                .state
                .lock()
                .host(account_id, &self.system_id)
                .cloned()
        }

        fn require_group_id(&self) -> String {
            self.group_id().expect("the fake device is in no group")
        }

        fn with_group(backend: Arc<FakeSettingsSyncBackend>, group_id: Option<&str>) -> Arc<Self> {
            let system_id = {
                let mut state = backend.state.lock();
                let system_id = format!("system-{}", state.next_device);
                state.next_device += 1;
                if let Some(group_id) = group_id {
                    state.add_host(FAKE_ACCOUNT_ID, &system_id, &system_id, group_id);
                }
                system_id
            };
            Arc::new(Self {
                backend,
                system_id,
                account_id: Mutex::new(Some(FAKE_ACCOUNT_ID)),
                websocket_connected: Mutex::new(true),
                websocket_status_senders: Mutex::new(Vec::new()),
            })
        }

        async fn wait_at_gate(&self, request: FakeRequest) {
            let gate = self.backend.state.lock().gates.remove(&request);
            if let Some(gate) = gate {
                gate.await.ok();
            }
        }

        fn check_account(&self, account_id: u32) -> Result<()> {
            if *self.account_id.lock() == Some(account_id) {
                Ok(())
            } else {
                Err(anyhow::Error::from(ClientApiError::NotSignedIn))
            }
        }

        async fn begin(&self, account_id: u32, request: FakeRequest) -> Result<()> {
            self.check_account(account_id)?;
            self.wait_at_gate(request).await;
            Ok(())
        }
    }

    #[async_trait]
    impl SettingsSyncServer for FakeSettingsSyncServer {
        fn account_id(&self) -> Option<u32> {
            *self.account_id.lock()
        }

        fn system_id(&self) -> Option<String> {
            Some(self.system_id.clone())
        }

        fn is_websocket_connected(&self) -> bool {
            *self.websocket_connected.lock()
        }

        fn websocket_status_updates(&self) -> Option<BoxStream<'static, bool>> {
            let (tx, rx) = mpsc::unbounded();
            self.websocket_status_senders.lock().push(tx);
            Some(Box::pin(rx))
        }

        async fn fetch(
            &self,
            account_id: u32,
            _kind: &str,
            check_version: Option<u64>,
        ) -> Result<GetSyncedSettingsResponse> {
            self.begin(account_id, FakeRequest::Fetch).await?;
            let mut state = self.backend.state.lock();
            if state.unimplemented {
                return Err(anyhow::Error::new(SyncNotImplementedError));
            }
            if let Some(status) = state.fetch_failure {
                return Err(server_error(status));
            }
            state.fetch_count += 1;
            let host = state.host(account_id, &self.system_id).cloned();
            let group_id = host.as_ref().map(|host| host.group_id.clone());
            let device_id = host.map(|host| host.id);
            let synced_settings = group_id
                .as_deref()
                .and_then(|group_id| state.docs.get(group_id))
                .cloned();
            let checked_version =
                group_id
                    .as_deref()
                    .zip(check_version)
                    .map(|(group_id, version)| {
                        if synced_settings
                            .as_ref()
                            .is_none_or(|head| head.version < version)
                        {
                            CheckedVersionStatus::NotReached
                        } else if let Some(stored) = state.find_revision(group_id, version) {
                            CheckedVersionStatus::Found {
                                operation_id: stored.operation_id.clone(),
                            }
                        } else {
                            CheckedVersionStatus::Pruned
                        }
                    });
            Ok(GetSyncedSettingsResponse {
                group_id,
                device_id,
                synced_settings,
                checked_version,
            })
        }

        async fn push(
            &self,
            account_id: u32,
            body: UpdateSyncedSettingsBody,
        ) -> Result<UpdateSyncedSettingsResult> {
            self.begin(account_id, FakeRequest::Push).await?;
            let mut state = self.backend.state.lock();
            if state.unimplemented {
                return Err(anyhow::Error::new(SyncNotImplementedError));
            }
            state.push_count += 1;
            state.push_operation_ids.push(body.operation_id.clone());
            if state.push_connection_failure {
                return Err(anyhow::Error::from(ClientApiError::ConnectionFailed {
                    host: String::from("fake"),
                    source: anyhow!("connection dropped"),
                }));
            }
            if let Some(status) = state.push_failure {
                return Err(server_error(status));
            }
            if state.busy_pushes > 0 {
                state.busy_pushes -= 1;
                return Ok(UpdateSyncedSettingsResult::Busy);
            }
            let Some(host) = state.host(account_id, &self.system_id).cloned() else {
                return Ok(UpdateSyncedSettingsResult::HostNotRegistered);
            };
            if body.expected_group_id != host.group_id || body.expected_device_id != host.id {
                return Ok(UpdateSyncedSettingsResult::GroupChanged);
            }
            let group_id = host.group_id;
            if let Some(racing_doc) = state.racing_docs.remove(&group_id) {
                state.store_head(&group_id, racing_doc, None);
            }
            if state.racing_pushes > 0 {
                state.racing_pushes -= 1;
                if let Some(mut head) = state.docs.get(&group_id).cloned() {
                    head.version += 1;
                    state.store_head(&group_id, head, Some(uuid::Uuid::new_v4().to_string()));
                }
            }
            let previous = state.docs.get(&group_id).cloned();
            let current = previous.as_ref().map(|head| head.version);
            if body.base_version != current
                || previous
                    .as_ref()
                    .is_some_and(|head| head.schema_epoch > body.schema_epoch)
            {
                return Ok(UpdateSyncedSettingsResult::Conflict);
            }
            let version = current.map_or(1, |version| version + 1);
            let next_head = SyncedSettings {
                version,
                schema_epoch: body.schema_epoch,
                doc: body.doc,
                updated_by_system_id: self.system_id.clone(),
                provenance: BTreeMap::new(),
                last_redaction_version: previous
                    .as_ref()
                    .map_or(0, |head| head.last_redaction_version),
                tombstone_floor_version: previous
                    .as_ref()
                    .map_or(0, |head| head.tombstone_floor_version),
            };
            state.store_head(&group_id, next_head, Some(body.operation_id));
            if let Some(host_mut) = state.host_mut(account_id, &self.system_id) {
                host_mut.last_synced_version = Some(version);
                host_mut.last_synced_at = Some(Timestamp(std::time::UNIX_EPOCH.into()));
            }
            if std::mem::take(&mut state.lose_next_push_response) {
                return Err(server_error(StatusCode::GATEWAY_TIMEOUT));
            }
            Ok(UpdateSyncedSettingsResult::Written(
                UpdateSyncedSettingsResponse { version },
            ))
        }

        async fn list_hosts(&self, account_id: u32) -> Result<Vec<SyncedSettingsHost>> {
            self.begin(account_id, FakeRequest::ListHosts).await?;
            Ok(self
                .backend
                .state
                .lock()
                .hosts
                .get(&account_id)
                .cloned()
                .unwrap_or_default())
        }

        async fn join_group(
            &self,
            account_id: u32,
            body: JoinSyncedSettingsGroupBody,
        ) -> Result<SyncedSettingsHost> {
            self.wait_at_gate(FakeRequest::EraseOrJoin).await;
            self.check_account(account_id)?;
            let mut state = self.backend.state.lock();
            if state.host(account_id, &self.system_id).is_some() {
                return Err(server_error(StatusCode::CONFLICT));
            }
            let group_id = state.resolve_group_target(body.group);
            Ok(state.add_host(account_id, &self.system_id, &body.label, &group_id))
        }

        async fn update_host(
            &self,
            account_id: u32,
            host_system_id: &str,
            body: UpdateSyncedSettingsHostBody,
        ) -> Result<SyncedSettingsHost> {
            if body.group.is_some() {
                self.wait_at_gate(FakeRequest::EraseOrJoin).await;
            }
            self.check_account(account_id)?;
            if (body.label.is_none() && body.group.is_none())
                || (body.group.is_some() && body.expected_current_group_id.is_none())
            {
                return Err(server_error(StatusCode::BAD_REQUEST));
            }
            let mut state = self.backend.state.lock();
            let target_group_exists = match &body.group {
                Some(SyncedSettingsGroupTarget::Existing { group_id }) => state
                    .hosts
                    .get(&account_id)
                    .is_some_and(|hosts| hosts.iter().any(|host| host.group_id == *group_id)),
                _ => true,
            };
            let new_group_id = {
                let current = state
                    .host(account_id, host_system_id)
                    .ok_or_else(|| server_error(StatusCode::NOT_FOUND))?;
                if current.id != body.expected_device_id
                    || body
                        .expected_current_group_id
                        .as_deref()
                        .is_some_and(|expected| current.group_id != expected)
                {
                    return Err(server_error(StatusCode::CONFLICT));
                }
                if !target_group_exists {
                    return Err(server_error(StatusCode::NOT_FOUND));
                }
                body.group.map(|target| state.resolve_group_target(target))
            };
            let host = state
                .host_mut(account_id, host_system_id)
                .ok_or_else(|| server_error(StatusCode::NOT_FOUND))?;
            let previous_group_id =
                new_group_id.map(|group_id| std::mem::replace(&mut host.group_id, group_id));
            if let Some(label) = body.label {
                host.label = label;
            }
            let updated_host = host.clone();
            if let Some(previous_group_id) = previous_group_id
                && previous_group_id != updated_host.group_id
            {
                state.remove_group_if_empty(&previous_group_id);
            }
            Ok(updated_host)
        }

        async fn delete_host(
            &self,
            account_id: u32,
            host_system_id: &str,
            expected_device_id: &str,
            expected_current_group_id: &str,
        ) -> Result<()> {
            self.check_account(account_id)?;
            let mut state = self.backend.state.lock();
            let hosts = state
                .hosts
                .get_mut(&account_id)
                .ok_or_else(|| server_error(StatusCode::NOT_FOUND))?;
            let index = hosts
                .iter()
                .position(|host| host.system_id == host_system_id)
                .ok_or_else(|| server_error(StatusCode::NOT_FOUND))?;
            if hosts[index].id != expected_device_id
                || hosts[index].group_id != expected_current_group_id
            {
                return Err(server_error(StatusCode::CONFLICT));
            }
            let group_id = hosts.remove(index).group_id;
            state.remove_group_if_empty(&group_id);
            Ok(())
        }

        async fn list_history(
            &self,
            account_id: u32,
            _kind: &str,
            limit: u32,
        ) -> Result<ListSyncedSettingsHistoryResponse> {
            self.begin(account_id, FakeRequest::History).await?;
            let mut state = self.backend.state.lock();
            if let Some(status) = state.fetch_failure {
                return Err(server_error(status));
            }
            state.list_history_calls += 1;
            let group_id = state.group_id(account_id, &self.system_id);
            let revisions = group_id
                .as_deref()
                .and_then(|group_id| state.revisions.get(group_id))
                .map(|revisions| {
                    revisions
                        .iter()
                        .rev()
                        .take(limit as usize)
                        .map(|entry| SyncedSettingsRevisionSummary {
                            version: entry.revision.version,
                            created_at: entry.revision.created_at,
                            system_id: entry.revision.system_id.clone(),
                            schema_epoch: entry.revision.schema_epoch,
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            Ok(ListSyncedSettingsHistoryResponse {
                group_id,
                revisions,
            })
        }

        async fn get_revision(
            &self,
            account_id: u32,
            _kind: &str,
            version: u64,
        ) -> Result<GetSyncedSettingsRevisionResponse> {
            self.begin(account_id, FakeRequest::History).await?;
            let state = self.backend.state.lock();
            if let Some(status) = state.fetch_failure {
                return Err(server_error(status));
            }
            let group_id = state
                .group_id(account_id, &self.system_id)
                .ok_or_else(|| server_error(StatusCode::PRECONDITION_FAILED))?;
            let revision = state
                .find_revision(&group_id, version)
                .map(|entry| entry.revision.clone())
                .ok_or_else(|| server_error(StatusCode::NOT_FOUND))?;
            Ok(GetSyncedSettingsRevisionResponse { group_id, revision })
        }

        async fn erase(
            &self,
            account_id: u32,
            scope: SyncedSettingsErasureScope,
            expected_group_id: Option<&str>,
            expected_device_id: Option<&str>,
        ) -> Result<()> {
            self.wait_at_gate(FakeRequest::EraseOrJoin).await;
            self.check_account(account_id)?;
            let mut state = self.backend.state.lock();
            match scope {
                SyncedSettingsErasureScope::Group => {
                    let Some(group_id) = state
                        .host(account_id, &self.system_id)
                        .filter(|host| {
                            expected_group_id == Some(host.group_id.as_str())
                                && expected_device_id == Some(host.id.as_str())
                        })
                        .map(|host| host.group_id.clone())
                    else {
                        return Err(anyhow!(
                            "this device moved to another sync group, review the sync status and try again"
                        ));
                    };
                    state.remove_group_data(&group_id);
                    state.next_group += 1;
                    let rotated_group_id = format!("group-{}", state.next_group);
                    if let Some(hosts) = state.hosts.get_mut(&account_id) {
                        for host in hosts.iter_mut().filter(|host| host.group_id == group_id) {
                            host.group_id = rotated_group_id.clone();
                        }
                    }
                }
                SyncedSettingsErasureScope::Account => {
                    let account_groups = state
                        .hosts
                        .remove(&account_id)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|host| host.group_id)
                        .collect::<BTreeSet<_>>();
                    for group_id in account_groups {
                        state.remove_group_if_empty(&group_id);
                    }
                }
            }
            Ok(())
        }
    }

    #[derive(Clone)]
    struct StoredRevision {
        revision: SyncedSettingsRevision,
        operation_id: Option<String>,
    }

    #[derive(Default)]
    struct BackendState {
        docs: HashMap<String, SyncedSettings>,
        revisions: HashMap<String, Vec<StoredRevision>>,
        hosts: HashMap<u32, Vec<SyncedSettingsHost>>,
        racing_docs: HashMap<String, SyncedSettings>,
        next_group: usize,
        next_device: usize,
        next_host_id: usize,
        fetch_count: usize,
        push_count: usize,
        push_operation_ids: Vec<String>,
        list_history_calls: usize,
        racing_pushes: usize,
        busy_pushes: usize,
        unimplemented: bool,
        fetch_failure: Option<StatusCode>,
        push_failure: Option<StatusCode>,
        push_connection_failure: bool,
        lose_next_push_response: bool,
        gates: HashMap<FakeRequest, oneshot::Receiver<()>>,
    }

    impl BackendState {
        fn add_host(
            &mut self,
            account_id: u32,
            system_id: &str,
            label: &str,
            group_id: &str,
        ) -> SyncedSettingsHost {
            self.next_host_id += 1;
            let host = SyncedSettingsHost {
                id: format!("host-{}", self.next_host_id),
                system_id: String::from(system_id),
                label: String::from(label),
                group_id: String::from(group_id),
                last_synced_at: None,
                last_synced_version: None,
            };
            self.hosts.entry(account_id).or_default().push(host.clone());
            host
        }

        fn host(&self, account_id: u32, system_id: &str) -> Option<&SyncedSettingsHost> {
            self.hosts
                .get(&account_id)?
                .iter()
                .find(|host| host.system_id == system_id)
        }

        fn host_mut(
            &mut self,
            account_id: u32,
            system_id: &str,
        ) -> Option<&mut SyncedSettingsHost> {
            self.hosts
                .get_mut(&account_id)?
                .iter_mut()
                .find(|host| host.system_id == system_id)
        }

        fn group_id(&self, account_id: u32, system_id: &str) -> Option<String> {
            self.host(account_id, system_id)
                .map(|host| host.group_id.clone())
        }

        fn find_revision(&self, group_id: &str, version: u64) -> Option<&StoredRevision> {
            self.revisions
                .get(group_id)?
                .iter()
                .rev()
                .find(|entry| entry.revision.version == version)
        }

        fn store_head(
            &mut self,
            group_id: &str,
            head: SyncedSettings,
            operation_id: Option<String>,
        ) {
            let revisions = self.revisions.entry(String::from(group_id)).or_default();
            revisions.retain(|entry| entry.revision.version != head.version);
            revisions.push(StoredRevision {
                revision: SyncedSettingsRevision {
                    version: head.version,
                    created_at: Timestamp(std::time::UNIX_EPOCH.into()),
                    system_id: head.updated_by_system_id.clone(),
                    schema_epoch: head.schema_epoch,
                    doc: head.doc.clone(),
                },
                operation_id,
            });
            let min_version = (head.version + 1).saturating_sub(MAX_FAKE_REVISIONS as u64);
            revisions.retain(|entry| entry.revision.version >= min_version);
            self.docs.insert(String::from(group_id), head);
        }

        fn resolve_group_target(&mut self, target: SyncedSettingsGroupTarget) -> String {
            match target {
                SyncedSettingsGroupTarget::Existing { group_id } => group_id,
                SyncedSettingsGroupTarget::New => {
                    self.next_group += 1;
                    format!("group-{}", self.next_group)
                }
            }
        }

        fn remove_group_if_empty(&mut self, group_id: &str) {
            if !self
                .hosts
                .values()
                .flatten()
                .any(|host| host.group_id == group_id)
            {
                self.remove_group_data(group_id);
            }
        }

        fn remove_group_data(&mut self, group_id: &str) {
            self.docs.remove(group_id);
            self.revisions.remove(group_id);
            self.racing_docs.remove(group_id);
        }
    }

    fn server_error(status: StatusCode) -> anyhow::Error {
        anyhow::Error::from(ClientApiError::ServerError {
            host: String::from("fake"),
            status,
            body: String::new(),
        })
    }
}
