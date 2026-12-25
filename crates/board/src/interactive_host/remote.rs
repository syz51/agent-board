//! Remote interactive-host RPC client used by `mcp_http/tools.rs`.
//!
//! Decouples the 5 remote thread/session MCP tools from concrete T3 RPC method strings and
//! raw JSON payload indexing, routing over `POST /v1/devices/{device}/rpc` with clean
//! fallback across online devices (including skipping pure-ACP hosts where
//! `InteractiveHost = None`).

use anyhow::{Result, bail};
use board_proto::{DeviceEntry, DeviceName, DeviceRpcRequest, DeviceStatus, DeviceStatusSource};
use futures_util::StreamExt as _;
use futures_util::stream::{FuturesOrdered, FuturesUnordered};
use serde_json::{Value, json};

use crate::client::Client;
use crate::interactive_host::NO_INTERACTIVE_HOST_MARKER;

pub const DEVICE_RPC_FEATURE: &str = "device-rpc-v1";

/// One project entry returned by remote interactive host project listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteProject {
    pub name: String,
    pub key: String,
    pub path: String,
    pub exists: bool,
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
    pub limit: Option<u32>,
}

/// One compact session entry returned by [`RemoteInteractiveHost::list_sessions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionItem {
    pub session_id: String,
    pub title: String,
    pub status: String,
    pub project: String,
    pub updated_at: String,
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
    pub status: String,
    pub title: String,
    pub run_count: Option<u64>,
    pub branch: Option<String>,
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
    pub project: String,
    pub status: String,
    pub reply: Option<String>,
}

/// Request options for [`RemoteInteractiveHost::send_message`].
#[derive(Debug, Clone)]
pub struct RemoteSessionSendRequest {
    pub session_id: String,
    pub message: String,
    pub device: Option<DeviceName>,
    pub wait_secs: Option<u64>,
}

/// Result of sending a message to a session on a remote interactive host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionSend {
    pub device: DeviceName,
    pub session_id: String,
    pub status: String,
    pub reply: Option<String>,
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

    /// Parallel fallback for read-only device RPCs. Mutating RPCs stay on sequential
    /// [`Self::call_device_rpc_with_fallback`].
    async fn call_readonly_with_fallback(
        &self,
        explicit_device: Option<DeviceName>,
        project_hint: Option<&str>,
        method: &str,
        params: Value,
        timeout_secs: u64,
        prefer_order: bool,
    ) -> Result<(DeviceName, Value)> {
        if let Some(device) = explicit_device {
            let val = self
                .call_device_rpc_ok(&device, method, params, timeout_secs)
                .await?;
            return Ok((device, val));
        }
        let candidates = self.rpc_candidates(project_hint).await?;
        if candidates.len() <= 1 {
            let Some(device) = candidates.into_iter().next() else {
                bail!("target not found on any online device");
            };
            let val = self
                .call_device_rpc_ok(&device, method, params, timeout_secs)
                .await?;
            return Ok((device, val));
        }

        if prefer_order {
            let mut futs: FuturesOrdered<_> = candidates
                .into_iter()
                .map(|device| {
                    let params = params.clone();
                    async move {
                        let res = self
                            .call_device_rpc_ok(&device, method, params, timeout_secs)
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
                async move {
                    let res = self
                        .call_device_rpc_ok(&device, method, params, timeout_secs)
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
        timeout_secs: u64,
    ) -> Result<(DeviceName, Value)> {
        if let Some(device) = explicit_device {
            let val = self
                .call_device_rpc_ok(&device, method, params, timeout_secs)
                .await?;
            return Ok((device, val));
        }
        let candidates = self.rpc_candidates(project_hint).await?;
        let mut last_err = None;
        for device in candidates {
            match self
                .call_device_rpc_ok(&device, method, params.clone(), timeout_secs)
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

    pub async fn list_projects(&self, device: Option<DeviceName>) -> Result<RemoteProjectsList> {
        let (device, val) = self
            .call_readonly_with_fallback(device, None, "t3.projects.list", json!({}), 15, true)
            .await?;
        let projects = val["projects"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|p| RemoteProject {
                name: p["name"].as_str().unwrap_or("?").to_owned(),
                key: p["key"].as_str().unwrap_or("").to_owned(),
                path: p["path"].as_str().unwrap_or("?").to_owned(),
                exists: p["exists"].as_bool() != Some(false),
            })
            .collect();
        Ok(RemoteProjectsList { device, projects })
    }

    pub async fn list_sessions(&self, req: RemoteSessionsRequest) -> Result<RemoteSessionsList> {
        let project_hint = req.project.clone();
        let mut params = json!({});
        if let Some(proj) = req.project {
            params["project"] = json!(proj);
        }
        if let Some(status) = req.status {
            params["status"] = json!(status);
        }
        if let Some(limit) = req.limit {
            params["limit"] = json!(limit);
        }
        let prefer_order = project_hint.is_none();
        let (device, val) = self
            .call_readonly_with_fallback(
                req.device,
                project_hint.as_deref(),
                "t3.threads.list",
                params,
                20,
                prefer_order,
            )
            .await?;
        let unread_projects = val["unread_projects"].as_u64().unwrap_or(0);
        let sessions: Vec<RemoteSessionItem> = val["threads"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|t| RemoteSessionItem {
                session_id: t["thread_id"].as_str().unwrap_or("?").to_owned(),
                title: t["title"].as_str().unwrap_or("").to_owned(),
                status: t["status"].as_str().unwrap_or("?").to_owned(),
                project: t["project"].as_str().unwrap_or("?").to_owned(),
                updated_at: t["updated_at"].as_str().unwrap_or("").to_owned(),
                settled: t["settled"].as_bool() == Some(true),
                open_prs: t["open_prs"].as_u64().unwrap_or(0),
            })
            .collect();
        let total = val["total"].as_u64().unwrap_or(sessions.len() as u64);
        Ok(RemoteSessionsList {
            device,
            sessions,
            total,
            unread_projects,
        })
    }

    pub async fn read_session(&self, req: RemoteSessionReadRequest) -> Result<RemoteSessionRead> {
        let mut params = json!({ "thread_id": req.session_id });
        if let Some(m) = req.messages {
            params["messages"] = json!(m);
        }
        if let Some(c) = req.max_chars {
            params["max_chars"] = json!(c);
        }
        let (device, val) = self
            .call_readonly_with_fallback(req.device, None, "t3.thread.read", params, 20, false)
            .await?;
        Ok(RemoteSessionRead {
            device,
            session_id: val["thread_id"].as_str().unwrap_or("?").to_owned(),
            status: val["status"].as_str().unwrap_or("?").to_owned(),
            title: val["title"].as_str().unwrap_or("").to_owned(),
            run_count: val["run_count"].as_u64(),
            branch: val["branch"].as_str().map(str::to_owned),
            settled: val["settled"].as_bool() == Some(true),
            archived: val["archived"].as_bool() == Some(true),
            messages: val["messages"].as_array().cloned().unwrap_or_default(),
            omitted_messages: val["omitted_messages"].as_u64().unwrap_or(0),
        })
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
        if let Some(title) = req.title {
            params["title"] = json!(title);
        }
        if let Some(base) = req.worktree_base {
            params["worktree_base"] = json!(base);
        }
        if let Some(branch) = req.branch {
            params["branch"] = json!(branch);
        }
        if req.local {
            params["local"] = json!(true);
        }
        if wait_secs > 0 {
            params["wait_secs"] = json!(wait_secs);
        }
        let (device, val) = self
            .call_device_rpc_with_fallback(
                req.device,
                Some(&project_hint),
                "t3.thread.launch",
                params,
                timeout_secs,
            )
            .await?;
        Ok(RemoteSessionLaunch {
            device,
            session_id: val["thread_id"].as_str().unwrap_or("?").to_owned(),
            project: val["project"].as_str().unwrap_or("?").to_owned(),
            status: val["status"].as_str().unwrap_or("starting").to_owned(),
            reply: val["reply"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        })
    }

    pub async fn send_message(&self, req: RemoteSessionSendRequest) -> Result<RemoteSessionSend> {
        let wait_secs = req.wait_secs.unwrap_or(0).min(25);
        let timeout_secs = (wait_secs + 25).min(60);
        let mut params = json!({
            "thread_id": req.session_id,
            "message": req.message,
        });
        if wait_secs > 0 {
            params["wait_secs"] = json!(wait_secs);
        }
        let (device, val) = self
            .call_device_rpc_with_fallback(req.device, None, "t3.thread.send", params, timeout_secs)
            .await?;
        Ok(RemoteSessionSend {
            device,
            session_id: val["thread_id"].as_str().unwrap_or("?").to_owned(),
            status: val["status"].as_str().unwrap_or("queued").to_owned(),
            reply: val["reply"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        })
    }
}

fn is_fallback_err(err: &anyhow::Error) -> bool {
    let msg = format!("{err:#}").to_ascii_lowercase();
    msg.contains("not found")
        || msg.contains("unknown project")
        || msg.contains(NO_INTERACTIVE_HOST_MARKER)
}
