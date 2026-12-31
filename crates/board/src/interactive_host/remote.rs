//! Remote interactive-host RPC client used by `mcp_http/tools.rs` and `board host --device`.
//!
//! Decouples remote host CLI and MCP tools from concrete T3 RPC method strings and raw JSON
//! payload indexing, routing over `POST /v1/devices/{device}/rpc` via `host.*` methods (with
//! transparent fallback to legacy `t3.*` methods when talking to an older daemon) and clean
//! fallback across online devices (including skipping pure-ACP hosts where
//! `InteractiveHost = None`).

use anyhow::{Result, bail};
use board_proto::{DeviceEntry, DeviceName, DeviceRpcRequest, DeviceStatus, DeviceStatusSource};
use futures_util::StreamExt as _;
use futures_util::stream::{FuturesOrdered, FuturesUnordered};
use serde_json::{Value, json};

use crate::client::Client;
use crate::interactive_host::{HostCapabilities, HostInfo, NO_INTERACTIVE_HOST_MARKER};

pub const DEVICE_RPC_FEATURE: &str = "device-rpc-v1";

/// One project entry returned by remote interactive host project listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteProject {
    pub id: String,
    pub name: String,
    pub key: String,
    pub path: String,
    pub exists: bool,
    pub default_branch: Option<String>,
}

/// Result of listing projects on one remote interactive host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteProjectsList {
    pub device: DeviceName,
    pub projects: Vec<RemoteProject>,
}

/// Request options for [`RemoteInteractiveHost::list_sessions`].
#[derive(Debug, Clone, Default)]
pub struct RemoteSessionsRequest {
    pub device: Option<DeviceName>,
    pub project: Option<String>,
    pub status: Option<String>,
    pub active: bool,
    pub limit: Option<u32>,
}

/// One compact session entry returned by [`RemoteInteractiveHost::list_sessions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionItem {
    pub session_id: String,
    pub agent_id: Option<String>,
    pub host_kind: Option<String>,
    pub title: String,
    pub status: String,
    pub project: String,
    pub cwd: Option<String>,
    pub updated_at: String,
    pub deep_link: Option<String>,
    pub last_message: Option<String>,
    pub settled: bool,
    pub open_prs: u64,
}

/// Result of listing interactive sessions on a remote device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionsList {
    pub device: DeviceName,
    pub sessions: Vec<RemoteSessionItem>,
    pub total: u64,
    pub unread_projects: u64,
}

/// Request options for [`RemoteInteractiveHost::read_session`].
#[derive(Debug, Clone)]
pub struct RemoteSessionReadRequest {
    pub session_id: String,
    pub device: Option<DeviceName>,
    pub messages: Option<u32>,
    pub max_chars: Option<u32>,
}

/// Result of reading a remote interactive session's state and bounded messages.
#[derive(Debug, Clone, PartialEq)]
pub struct RemoteSessionRead {
    pub device: DeviceName,
    pub session_id: String,
    pub agent_id: Option<String>,
    pub host_kind: Option<String>,
    pub project: Option<String>,
    pub cwd: Option<String>,
    pub status: String,
    pub title: String,
    pub run_count: Option<u64>,
    pub branch: Option<String>,
    pub deep_link: Option<String>,
    pub updated_at: Option<String>,
    pub last_message: Option<String>,
    pub settled: bool,
    pub archived: bool,
    pub messages: Vec<Value>,
    pub omitted_messages: u64,
}

/// Request options for [`RemoteInteractiveHost::launch_session`].
#[derive(Debug, Clone)]
pub struct RemoteSessionLaunchRequest {
    pub project: String,
    pub prompt: String,
    pub device: Option<DeviceName>,
    pub title: Option<String>,
    pub worktree: Option<String>,
    pub worktree_base: Option<String>,
    pub branch: Option<String>,
    pub local: bool,
    pub wait_secs: Option<u64>,
}

/// Result of launching a session on a remote interactive host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionLaunch {
    pub device: DeviceName,
    pub session_id: String,
    pub agent_id: Option<String>,
    pub host_kind: Option<String>,
    pub project: String,
    pub cwd: Option<String>,
    pub title: Option<String>,
    pub deep_link: Option<String>,
    pub updated_at: Option<String>,
    pub status: String,
    pub reply: Option<String>,
}

/// Request options for [`RemoteInteractiveHost::send_message`].
#[derive(Debug, Clone)]
pub struct RemoteSessionSendRequest {
    pub session_id: String,
    pub message: String,
    pub device: Option<DeviceName>,
    pub steer: bool,
    pub wait_secs: Option<u64>,
}

/// Result of sending a message to a session on a remote interactive host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionSend {
    pub device: DeviceName,
    pub session_id: String,
    pub host_kind: Option<String>,
    pub delivered: bool,
    pub status: String,
    pub title: Option<String>,
    pub last_message: Option<String>,
    pub reply: Option<String>,
}

/// Request options for [`RemoteInteractiveHost::interrupt_session`].
#[derive(Debug, Clone)]
pub struct RemoteSessionInterruptRequest {
    pub session_id: String,
    pub device: Option<DeviceName>,
}

/// Result of interrupting a session on a remote interactive host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionInterrupt {
    pub device: DeviceName,
    pub session_id: String,
    pub host_kind: Option<String>,
    pub interrupted: bool,
    pub status: String,
    pub title: Option<String>,
}

/// Typed client for remote interactive-host RPCs routed through the board server's
/// `POST /v1/devices/{device}/rpc` bridge.
#[derive(Clone)]
pub struct RemoteInteractiveHost {
    client: Client,
}

impl RemoteInteractiveHost {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    async fn rpc_candidates(&self, project_hint: Option<&str>) -> Result<Vec<DeviceName>> {
        let devices = self.client.list_devices().await?;
        let hint_lower = project_hint.map(|h| h.trim().to_ascii_lowercase());
        let mut eligible: Vec<DeviceEntry> = devices
            .iter()
            .filter(|d| {
                d.status == DeviceStatus::Online
                    && d.status_source == DeviceStatusSource::Heartbeat
                    && d.protocol_features.iter().any(|f| f == DEVICE_RPC_FEATURE)
            })
            .cloned()
            .collect();
        if eligible.is_empty() {
            let online: Vec<&str> = devices
                .iter()
                .filter(|d| {
                    d.status == DeviceStatus::Online
                        && d.status_source == DeviceStatusSource::Heartbeat
                })
                .map(|d| d.name.as_str())
                .collect();
            if online.is_empty() {
                bail!("no online devices available for interactive host RPC");
            }
            bail!(
                "no online device advertises {DEVICE_RPC_FEATURE} (online: {})",
                online.join(", ")
            );
        }
        let repo_match = |d: &DeviceEntry| -> bool {
            let Some(hint) = hint_lower.as_deref().filter(|h| !h.is_empty()) else {
                return false;
            };
            d.repos.iter().any(|r| {
                let rl = r.to_ascii_lowercase();
                rl == hint || rl.rsplit('/').next().is_some_and(|short| short == hint)
            })
        };
        eligible.sort_by(|a, b| {
            a.drain
                .cmp(&b.drain)
                .then_with(|| repo_match(b).cmp(&repo_match(a)))
                .then_with(|| b.preference.cmp(&a.preference))
                .then_with(|| b.free_units.unwrap_or(0).cmp(&a.free_units.unwrap_or(0)))
                .then_with(|| a.name.cmp(&b.name))
        });
        Ok(eligible.into_iter().map(|d| d.name).collect())
    }

    async fn call_device_rpc_ok(
        &self,
        device: &DeviceName,
        method: &str,
        params: Value,
        timeout_secs: u64,
    ) -> Result<Value> {
        let resp = self
            .client
            .device_rpc(
                device,
                &DeviceRpcRequest {
                    method: method.to_owned(),
                    params,
                    timeout_secs: Some(timeout_secs),
                },
            )
            .await?;
        if !resp.ok {
            bail!(
                "{}",
                resp.error
                    .unwrap_or_else(|| format!("device {device} RPC {method} failed"))
            );
        }
        Ok(resp.result.unwrap_or(Value::Null))
    }

    async fn call_device_rpc_with_legacy(
        &self,
        device: &DeviceName,
        method: &str,
        params: Value,
        legacy: Option<(&str, Value)>,
        timeout_secs: u64,
    ) -> Result<Value> {
        match self
            .call_device_rpc_ok(device, method, params, timeout_secs)
            .await
        {
            Ok(val) => Ok(val),
            Err(err) if is_unknown_rpc_method(&err) => {
                if let Some((legacy_method, legacy_params)) = legacy {
                    self.call_device_rpc_ok(device, legacy_method, legacy_params, timeout_secs)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Parallel fallback for read-only device RPCs. Mutating RPCs stay on sequential
    /// [`Self::call_device_rpc_with_fallback`].
    #[allow(clippy::too_many_arguments)]
    async fn call_readonly_with_fallback(
        &self,
        explicit_device: Option<DeviceName>,
        project_hint: Option<&str>,
        method: &str,
        params: Value,
        legacy: Option<(&str, Value)>,
        timeout_secs: u64,
        prefer_order: bool,
    ) -> Result<(DeviceName, Value)> {
        if let Some(device) = explicit_device {
            let val = self
                .call_device_rpc_with_legacy(&device, method, params, legacy, timeout_secs)
                .await?;
            return Ok((device, val));
        }
        let candidates = self.rpc_candidates(project_hint).await?;
        if candidates.len() <= 1 {
            let Some(device) = candidates.into_iter().next() else {
                bail!("target not found on any online device");
            };
            let val = self
                .call_device_rpc_with_legacy(&device, method, params, legacy, timeout_secs)
                .await?;
            return Ok((device, val));
        }

        if prefer_order {
            let mut futs: FuturesOrdered<_> = candidates
                .into_iter()
                .map(|device| {
                    let params = params.clone();
                    let legacy = legacy.clone();
                    async move {
                        let res = self
                            .call_device_rpc_with_legacy(
                                &device,
                                method,
                                params,
                                legacy,
                                timeout_secs,
                            )
                            .await;
                        (device, res)
                    }
                })
                .collect();
            let mut last_fallback = None;
            while let Some((device, res)) = futs.next().await {
                match res {
                    Ok(val) => return Ok((device, val)),
                    Err(err) if is_fallback_err(&err) => last_fallback = Some(err),
                    Err(err) => return Err(err),
                }
            }
            return Err(last_fallback
                .unwrap_or_else(|| anyhow::anyhow!("target not found on any online device")));
        }

        let mut futs: FuturesUnordered<_> = candidates
            .into_iter()
            .map(|device| {
                let params = params.clone();
                let legacy = legacy.clone();
                async move {
                    let res = self
                        .call_device_rpc_with_legacy(&device, method, params, legacy, timeout_secs)
                        .await;
                    (device, res)
                }
            })
            .collect();
        let mut first_hard_err = None;
        let mut last_fallback = None;
        while let Some((device, res)) = futs.next().await {
            match res {
                Ok(val) => return Ok((device, val)),
                Err(err) if is_fallback_err(&err) => last_fallback = Some(err),
                Err(err) => {
                    if first_hard_err.is_none() {
                        first_hard_err = Some(err);
                    }
                }
            }
        }
        Err(first_hard_err
            .or(last_fallback)
            .unwrap_or_else(|| anyhow::anyhow!("target not found on any online device")))
    }

    async fn call_device_rpc_with_fallback(
        &self,
        explicit_device: Option<DeviceName>,
        project_hint: Option<&str>,
        method: &str,
        params: Value,
        legacy: Option<(&str, Value)>,
        timeout_secs: u64,
    ) -> Result<(DeviceName, Value)> {
        if let Some(device) = explicit_device {
            let val = self
                .call_device_rpc_with_legacy(&device, method, params, legacy, timeout_secs)
                .await?;
            return Ok((device, val));
        }
        let candidates = self.rpc_candidates(project_hint).await?;
        let mut last_err = None;
        for device in candidates {
            match self
                .call_device_rpc_with_legacy(
                    &device,
                    method,
                    params.clone(),
                    legacy.clone(),
                    timeout_secs,
                )
                .await
            {
                Ok(val) => return Ok((device, val)),
                Err(err) if is_fallback_err(&err) => {
                    last_err = Some(err);
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow::anyhow!("target not found on any online device")))
    }

    pub async fn info(&self, device: Option<DeviceName>) -> Result<(DeviceName, HostInfo)> {
        let (device, val) = self
            .call_readonly_with_fallback(device, None, "host.info", json!({}), None, 15, true)
            .await?;
        let caps = &val["capabilities"];
        let info = HostInfo {
            kind: val["kind"].as_str().unwrap_or("none").to_owned(),
            device: val["device"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| Some(device.to_string())),
            available: val["available"].as_bool().unwrap_or(false),
            capabilities: HostCapabilities {
                supports_steer: caps["supports_steer"].as_bool().unwrap_or(false),
                supports_interrupt: caps["supports_interrupt"].as_bool().unwrap_or(false),
                supports_pr_link: caps["supports_pr_link"].as_bool().unwrap_or(false),
                supports_worktree_create: caps["supports_worktree_create"]
                    .as_bool()
                    .unwrap_or(false),
            },
        };
        Ok((device, info))
    }

    pub async fn list_projects(&self, device: Option<DeviceName>) -> Result<RemoteProjectsList> {
        let (device, val) = self
            .call_readonly_with_fallback(
                device,
                None,
                "host.projects.list",
                json!({}),
                Some(("t3.projects.list", json!({}))),
                15,
                true,
            )
            .await?;
        Ok(parse_projects_list(device, &val))
    }

    pub async fn list_sessions(&self, req: RemoteSessionsRequest) -> Result<RemoteSessionsList> {
        let project_hint = req.project.clone();
        let mut params = json!({});
        let mut legacy_params = json!({});
        if let Some(proj) = req.project {
            params["project"] = json!(proj);
            legacy_params["project"] = json!(proj);
        }
        if let Some(status) = req.status {
            params["status"] = json!(status);
            legacy_params["status"] = json!(status);
        } else if req.active {
            params["active"] = json!(true);
            legacy_params["status"] = json!("running");
        }
        if let Some(limit) = req.limit {
            params["limit"] = json!(limit);
            legacy_params["limit"] = json!(limit);
        }
        let prefer_order = project_hint.is_none();
        let (device, val) = self
            .call_readonly_with_fallback(
                req.device,
                project_hint.as_deref(),
                "host.sessions.list",
                params,
                Some(("t3.threads.list", legacy_params)),
                20,
                prefer_order,
            )
            .await?;
        Ok(parse_sessions_list(device, &val))
    }

    pub async fn read_session(&self, req: RemoteSessionReadRequest) -> Result<RemoteSessionRead> {
        let mut params = json!({ "session_id": req.session_id });
        let mut legacy_params = json!({ "thread_id": req.session_id });
        if let Some(m) = req.messages {
            params["messages"] = json!(m);
            legacy_params["messages"] = json!(m);
        }
        if let Some(c) = req.max_chars {
            params["max_chars"] = json!(c);
            legacy_params["max_chars"] = json!(c);
        }
        let (device, val) = self
            .call_readonly_with_fallback(
                req.device,
                None,
                "host.session.read",
                params,
                Some(("t3.thread.read", legacy_params)),
                20,
                false,
            )
            .await?;
        Ok(parse_session_read(device, &val))
    }

    pub async fn launch_session(
        &self,
        req: RemoteSessionLaunchRequest,
    ) -> Result<RemoteSessionLaunch> {
        let project_hint = req.project.clone();
        let wait_secs = req.wait_secs.unwrap_or(0).min(25);
        let timeout_secs = (wait_secs + 25).min(60);
        let mut params = json!({
            "project": req.project,
            "prompt": req.prompt,
        });
        let mut legacy_params = params.clone();
        if let Some(title) = req.title {
            params["title"] = json!(title);
            legacy_params["title"] = json!(title);
        }
        if let Some(worktree) = req.worktree {
            params["worktree"] = json!(worktree);
            if matches!(
                worktree.trim().to_ascii_lowercase().as_str(),
                "none" | "local" | "false"
            ) {
                legacy_params["local"] = json!(true);
            } else if !matches!(
                worktree.trim().to_ascii_lowercase().as_str(),
                "auto" | "new" | "true"
            ) {
                legacy_params["worktree_base"] = json!(worktree);
            }
        }
        if let Some(base) = req.worktree_base {
            params["worktree_base"] = json!(base);
            legacy_params["worktree_base"] = json!(base);
        }
        if let Some(branch) = req.branch {
            params["branch"] = json!(branch);
            legacy_params["branch"] = json!(branch);
        }
        if req.local {
            params["local"] = json!(true);
            legacy_params["local"] = json!(true);
        }
        if wait_secs > 0 {
            params["wait_secs"] = json!(wait_secs);
            legacy_params["wait_secs"] = json!(wait_secs);
        }
        let (device, val) = self
            .call_device_rpc_with_fallback(
                req.device,
                Some(&project_hint),
                "host.session.launch",
                params,
                Some(("t3.thread.launch", legacy_params)),
                timeout_secs,
            )
            .await?;
        Ok(parse_session_launch(device, &val))
    }

    pub async fn send_message(&self, req: RemoteSessionSendRequest) -> Result<RemoteSessionSend> {
        let wait_secs = req.wait_secs.unwrap_or(0).min(25);
        let timeout_secs = (wait_secs + 25).min(60);
        let mut params = json!({
            "session_id": req.session_id,
            "message": req.message,
        });
        let mut legacy_params = json!({
            "thread_id": req.session_id,
            "message": req.message,
        });
        if req.steer {
            params["steer"] = json!(true);
        }
        if wait_secs > 0 {
            params["wait_secs"] = json!(wait_secs);
            legacy_params["wait_secs"] = json!(wait_secs);
        }
        let legacy = (!req.steer).then_some(("t3.thread.send", legacy_params));
        let (device, val) = self
            .call_device_rpc_with_fallback(
                req.device,
                None,
                "host.session.send",
                params,
                legacy,
                timeout_secs,
            )
            .await?;
        Ok(parse_session_send(device, &val))
    }

    pub async fn interrupt_session(
        &self,
        req: RemoteSessionInterruptRequest,
    ) -> Result<RemoteSessionInterrupt> {
        let params = json!({ "session_id": req.session_id });
        let (device, val) = self
            .call_device_rpc_with_fallback(
                req.device,
                None,
                "host.session.interrupt",
                params,
                None,
                20,
            )
            .await?;
        Ok(RemoteSessionInterrupt {
            device,
            session_id: val["session_id"]
                .as_str()
                .unwrap_or(&req.session_id)
                .to_owned(),
            host_kind: val["host_kind"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            interrupted: val["interrupted"].as_bool().unwrap_or(true),
            status: val["status"].as_str().unwrap_or("interrupted").to_owned(),
            title: val["title"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        })
    }
}

fn is_unknown_rpc_method(err: &anyhow::Error) -> bool {
    format!("{err:#}")
        .to_ascii_lowercase()
        .contains("unknown device rpc method")
}

fn is_fallback_err(err: &anyhow::Error) -> bool {
    let msg = format!("{err:#}").to_ascii_lowercase();
    msg.contains("not found")
        || msg.contains("unknown project")
        || msg.contains(NO_INTERACTIVE_HOST_MARKER)
}

/// Parses a `host.projects.list` / `device_rpc::handle_projects_list` JSON payload into
/// a typed [`RemoteProjectsList`].
pub(crate) fn parse_projects_list(device: DeviceName, val: &Value) -> RemoteProjectsList {
    let projects = val["projects"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| {
            let name = p["name"].as_str().unwrap_or("?").to_owned();
            let key = p["key"].as_str().unwrap_or("").to_owned();
            let id = p["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    if key.is_empty() {
                        name.clone()
                    } else {
                        key.clone()
                    }
                });
            let path = p["root_path"]
                .as_str()
                .or_else(|| p["path"].as_str())
                .unwrap_or("?")
                .to_owned();
            RemoteProject {
                id,
                name,
                key,
                path,
                exists: p["exists"].as_bool() != Some(false),
                default_branch: p["default_branch"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
            }
        })
        .collect();
    RemoteProjectsList { device, projects }
}

/// Parses a `host.sessions.list` / `device_rpc::handle_sessions_list` JSON payload into
/// a typed [`RemoteSessionsList`].
pub(crate) fn parse_sessions_list(device: DeviceName, val: &Value) -> RemoteSessionsList {
    let unread_projects = val["unread_projects"].as_u64().unwrap_or(0);
    let raw_items = val["sessions"]
        .as_array()
        .or_else(|| val["threads"].as_array());
    let sessions: Vec<RemoteSessionItem> = raw_items
        .into_iter()
        .flatten()
        .map(|t| RemoteSessionItem {
            session_id: t["session_id"]
                .as_str()
                .or_else(|| t["thread_id"].as_str())
                .unwrap_or("?")
                .to_owned(),
            agent_id: t["agent_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            host_kind: t["host_kind"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            title: t["title"].as_str().unwrap_or("").to_owned(),
            status: t["status"].as_str().unwrap_or("?").to_owned(),
            project: t["project"].as_str().unwrap_or("?").to_owned(),
            cwd: t["cwd"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            updated_at: t["updated_at"].as_str().unwrap_or("").to_owned(),
            deep_link: t["deep_link"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            last_message: t["last_message"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            settled: t["settled"].as_bool() == Some(true),
            open_prs: t["open_prs"].as_u64().unwrap_or(0),
        })
        .collect();
    let total = val["total"].as_u64().unwrap_or(sessions.len() as u64);
    RemoteSessionsList {
        device,
        sessions,
        total,
        unread_projects,
    }
}

/// Parses a `host.session.read` / `device_rpc::handle_session_read` JSON payload into
/// a typed [`RemoteSessionRead`].
pub(crate) fn parse_session_read(device: DeviceName, val: &Value) -> RemoteSessionRead {
    let messages = val["messages"].as_array().cloned().unwrap_or_default();
    let last_message = val["last_message"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            messages
                .last()
                .and_then(|m| m["text"].as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
    RemoteSessionRead {
        device,
        session_id: val["session_id"]
            .as_str()
            .or_else(|| val["thread_id"].as_str())
            .unwrap_or("?")
            .to_owned(),
        agent_id: val["agent_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        host_kind: val["host_kind"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        project: val["project"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        cwd: val["cwd"]
            .as_str()
            .or_else(|| val["worktree"].as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        status: val["status"].as_str().unwrap_or("?").to_owned(),
        title: val["title"].as_str().unwrap_or("").to_owned(),
        run_count: val["run_count"].as_u64(),
        branch: val["branch"].as_str().map(str::to_owned),
        deep_link: val["deep_link"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        updated_at: val["updated_at"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        last_message,
        settled: val["settled"].as_bool() == Some(true),
        archived: val["archived"].as_bool() == Some(true),
        messages,
        omitted_messages: val["omitted_messages"].as_u64().unwrap_or(0),
    }
}

/// Parses a `host.session.launch` / `device_rpc::handle_session_launch` JSON payload into
/// a typed [`RemoteSessionLaunch`].
pub(crate) fn parse_session_launch(device: DeviceName, val: &Value) -> RemoteSessionLaunch {
    RemoteSessionLaunch {
        device,
        session_id: val["session_id"]
            .as_str()
            .or_else(|| val["thread_id"].as_str())
            .unwrap_or("?")
            .to_owned(),
        agent_id: val["agent_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        host_kind: val["host_kind"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        project: val["project"].as_str().unwrap_or("?").to_owned(),
        cwd: val["cwd"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        title: val["title"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        deep_link: val["deep_link"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        updated_at: val["updated_at"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        status: val["status"].as_str().unwrap_or("starting").to_owned(),
        reply: val["reply"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
    }
}

/// Parses a `host.session.send` / `device_rpc::handle_session_send` JSON payload into
/// a typed [`RemoteSessionSend`].
pub(crate) fn parse_session_send(device: DeviceName, val: &Value) -> RemoteSessionSend {
    let reply = val["reply"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let last_message = val["last_message"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| reply.clone());
    RemoteSessionSend {
        device,
        session_id: val["session_id"]
            .as_str()
            .or_else(|| val["thread_id"].as_str())
            .unwrap_or("?")
            .to_owned(),
        host_kind: val["host_kind"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        delivered: val["delivered"]
            .as_bool()
            .or_else(|| val["sent"].as_bool())
            .unwrap_or(true),
        status: val["status"].as_str().unwrap_or("queued").to_owned(),
        title: val["title"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        last_message,
        reply,
    }
}
