//! Who is calling: a device (by bearer token) or the user (by token or Tailscale identity),
//! plus the agent the device speaks for (`X-Board-Agent`).

use axum::extract::FromRequestParts;
use axum::http::HeaderMap;
use axum::http::request::Parts;
use board_proto::{AGENT_HEADER, AgentId, DeviceName, RequestActor};
use rusqlite::OptionalExtension;
use sha2::{Digest, Sha256};

use crate::db::parse_id;
use crate::error::{Error, Result, forbidden, invalid, unauthorized};
use crate::state::AppState;

/// Header `tailscale serve` sets to the logged-in user's login name.
pub(crate) const IDENTITY_HEADER: &str = "tailscale-user-login";

/// Privilege scope of a device bearer token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceTokenKind {
    /// Standard device token: acts for its own device and agents on normal routes.
    Device,
    /// Full user token (`--user`): acts as the user on every route.
    User,
    /// Scoped approver token (`--approver`): accepted solely on the approved-change
    /// endpoints (`board approved ...`) and refused on every other `/v1` route.
    Approver,
}

#[derive(Debug, Clone)]
pub(crate) enum Role {
    /// A device token; `kind` separates regular, full `--user`, and scoped `--approver` tokens.
    Device {
        name: DeviceName,
        kind: DeviceTokenKind,
    },
    /// The browser user, identified by `tailscale serve`.
    User,
}

/// An authenticated caller for normal `/v1` routes. Rejects [`DeviceTokenKind::Approver`]
/// tokens so approver tokens can never reach any non-approved endpoint.
#[derive(Debug, Clone)]
pub(crate) struct Caller {
    pub role: Role,
    /// The agent named in `X-Board-Agent`, if any.
    pub agent: Option<AgentId>,
}

/// An authenticated caller for the approved-change endpoints (`*/approved*`). Accepts
/// [`DeviceTokenKind::Approver`] tokens in addition to normal and `--user` callers.
#[derive(Debug, Clone)]
pub(crate) struct ApprovedCaller(pub Caller);

impl Caller {
    pub fn is_user(&self) -> bool {
        matches!(
            self.role,
            Role::User
                | Role::Device {
                    kind: DeviceTokenKind::User,
                    ..
                }
        )
    }

    /// Whether this caller may apply a user-approved change (`*/approved*` routes):
    /// Tailscale browser user, full `--user` device token, or scoped `--approver` token.
    pub fn can_approve(&self) -> bool {
        matches!(
            self.role,
            Role::User
                | Role::Device {
                    kind: DeviceTokenKind::User | DeviceTokenKind::Approver,
                    ..
                }
        )
    }

    pub fn require_user(&self) -> Result<()> {
        if self.is_user() {
            Ok(())
        } else {
            Err(forbidden(
                "only the user may do this",
                "ask the user (ask_user), or use a token created with --user",
            ))
        }
    }

    /// Checks that the request speaks for `agent`: `X-Board-Agent` must name it.
    pub fn act_as(&self, agent: &AgentId) -> Result<()> {
        check_known_agent_id("agent", agent)?;
        match &self.agent {
            Some(header) if header == agent => Ok(()),
            Some(header) => Err(forbidden(
                format!("X-Board-Agent is {header} but the request acts for {agent}"),
                "send the same agent id in X-Board-Agent and in the body",
            )),
            None => Err(invalid(
                format!("X-Board-Agent is missing; the request acts for {agent}"),
                format!("send the header X-Board-Agent: {agent}"),
            )),
        }
    }

    /// Resolves who acts in a task mutation (`PATCH /v1/tasks/{id}`,
    /// `POST /v1/boards/{slug}/rank`):
    /// - `Some(RequestActor::Agent(agent))` requires a matching `X-Board-Agent` header.
    /// - `Some(RequestActor::User)` or `None` is accepted only for an authenticated user
    ///   (`self.is_user()`) without `X-Board-Agent`, returning `Ok(None)` (actor `"user"`).
    pub fn resolve_task_actor(&self, body_agent: Option<&RequestActor>) -> Result<Option<AgentId>> {
        match body_agent {
            Some(RequestActor::Agent(agent)) => {
                self.act_as(agent)?;
                Ok(Some(agent.clone()))
            }
            Some(RequestActor::User) => {
                if !self.is_user() {
                    return Err(forbidden(
                        "only the user may act as \"user\"",
                        "send your agent id in X-Board-Agent and in the body, or use a user session",
                    ));
                }
                if let Some(header) = &self.agent {
                    return Err(forbidden(
                        format!("X-Board-Agent is {header} but the request acts for user"),
                        "omit X-Board-Agent to act as the user, or send the same agent id in X-Board-Agent and in the body",
                    ));
                }
                Ok(None)
            }
            None => {
                if !self.is_user() {
                    return Err(invalid(
                        "agent is required",
                        "send your agent id in X-Board-Agent and in the body",
                    ));
                }
                if let Some(header) = &self.agent {
                    return Err(forbidden(
                        format!("X-Board-Agent is {header} but the request omits agent"),
                        "omit X-Board-Agent to act as the user, or send the same agent id in X-Board-Agent and in the body",
                    ));
                }
                Ok(None)
            }
        }
    }

    /// Checks that a device token acts for its own device; the user may name any device.
    pub fn act_for_device(&self, device: &DeviceName) -> Result<()> {
        match self.device() {
            Some(own) if own != device && !self.is_user() => Err(forbidden(
                format!("this token belongs to device {own}, not {device}"),
                format!("send your own device: device={own}"),
            )),
            _ => Ok(()),
        }
    }

    /// The agent from `X-Board-Agent`, required.
    pub fn agent(&self) -> Result<&AgentId> {
        self.agent.as_ref().ok_or_else(|| {
            invalid(
                "X-Board-Agent is missing",
                "send the header X-Board-Agent: <your agent id>",
            )
        })
    }

    /// The event actor: the agent from `X-Board-Agent`, `device:<name>` for a non-user
    /// device token omitting `X-Board-Agent`, or `"user"` strictly for authenticated user
    /// callers (`--user` token or Tailscale browser session) without `X-Board-Agent`.
    pub fn actor(&self) -> String {
        if let Some(agent) = &self.agent {
            return agent.to_string();
        }
        match &self.role {
            Role::Device { name, kind } if *kind != DeviceTokenKind::User => {
                format!("device:{name}")
            }
            Role::User | Role::Device { .. } => "user".to_owned(),
        }
    }

    /// Where a user answer came from.
    pub fn answered_via(&self) -> &'static str {
        match self.role {
            Role::User => "web",
            Role::Device { .. } => "cli",
        }
    }

    pub fn device(&self) -> Option<&DeviceName> {
        match &self.role {
            Role::Device { name, .. } => Some(name),
            Role::User => None,
        }
    }
}

/// Lowercase hex SHA-256 of a token, as stored.
pub(crate) fn hash_token(token: &str) -> String {
    hex(&Sha256::digest(token.as_bytes()))
}

/// A new random 32-byte token, hex-encoded.
pub(crate) fn new_token() -> String {
    random_hex::<32>()
}

/// `N` random bytes, hex-encoded.
pub(crate) fn random_hex<const N: usize>() -> String {
    let mut bytes = [0u8; N];
    rand::fill(&mut bytes);
    hex(&bytes)
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    headers
        .get(name)
        .map(|v| {
            v.to_str().map_err(|_| {
                invalid(
                    format!("header {name} is not ASCII text"),
                    format!("send {name} as plain text"),
                )
            })
        })
        .transpose()
}

/// Refuses unrecognized [`AgentId`] sources at server API boundaries with `400 invalid`.
pub(crate) fn check_known_agent_id(field: &str, id: &AgentId) -> Result<()> {
    id.check_known_source().map_err(|e| {
        invalid(
            format!("{field}: {e}"),
            format!(
                "send an agent id with a supported source ({})",
                board_proto::KNOWN_AGENT_SOURCES
            ),
        )
    })
}

pub(crate) fn cross_device_agent_forbidden(
    agent: &AgentId,
    owner_device: &DeviceName,
    caller_device: &DeviceName,
) -> Error {
    forbidden(
        format!(
            "agent {agent} is registered on device {owner_device}, but this token belongs to device {caller_device}"
        ),
        format!(
            "act as {agent} from device {owner_device}, or ask the user to move {agent} with a user token"
        ),
    )
}

/// Authenticates a request's headers against the server's device table or Tailscale
/// identity header. When `allow_approver` is `false`, a [`DeviceTokenKind::Approver`]
/// token is refused with `403 forbidden`.
pub(crate) async fn authenticate_parts(
    parts: &mut Parts,
    state: &AppState,
    allow_approver: bool,
) -> Result<Caller> {
    let agent = header(&parts.headers, AGENT_HEADER)?
        .map(|v| {
            let id = v.parse::<AgentId>().map_err(|e| {
                invalid(
                    format!("X-Board-Agent: {e}"),
                    "send your agent id, such as t3:<thread id> or claude:<session id>",
                )
            })?;
            id.check_known_source().map_err(|e| {
                invalid(
                    format!("X-Board-Agent: {e}"),
                    "send your agent id, such as t3:<thread id> or claude:<session id>",
                )
            })?;
            Ok::<_, Error>(id)
        })
        .transpose()?;
    let bearer = header(&parts.headers, "authorization")?
        .map(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
                .map(str::trim)
                .ok_or_else(|| {
                    unauthorized(
                        "Authorization must be a bearer token",
                        "send Authorization: Bearer <device token>",
                    )
                })
        })
        .transpose()?;
    if let Some(token) = bearer {
        let hash = hash_token(token);
        let agent_id = agent.clone();
        let (device, agent_device) = state
            .read(move |cx| {
                let device = cx
                    .db
                    .query_row(
                        "SELECT name, user, approver FROM devices WHERE token_hash = ?1 \
                         AND revoked_at IS NULL",
                        [&hash],
                        |r| {
                            let name = parse_id::<DeviceName>(&r.get::<_, String>(0)?)?;
                            let user: bool = r.get(1)?;
                            let approver: bool = r.get(2)?;
                            // Fail closed: an approver row never grants full user rights.
                            let kind = if approver {
                                DeviceTokenKind::Approver
                            } else if user {
                                DeviceTokenKind::User
                            } else {
                                DeviceTokenKind::Device
                            };
                            Ok((name, kind))
                        },
                    )
                    .optional()?;
                let agent_device = match (&device, agent_id.as_ref()) {
                    (Some((name, DeviceTokenKind::Device)), Some(id))
                        if id.dispatch_device().is_none_or(|owner| owner == *name) =>
                    {
                        cx.db
                            .query_row(
                                "SELECT device FROM agents WHERE id = ?1",
                                [id.as_str()],
                                |r| parse_id::<DeviceName>(&r.get::<_, String>(0)?),
                            )
                            .optional()?
                    }
                    _ => None,
                };
                Ok((device, agent_device))
            })
            .await?;
        let Some((name, kind)) = device else {
            return Err(unauthorized(
                "the device token is unknown or revoked",
                "log in again with `board login` and a new token from the user",
            ));
        };
        if kind == DeviceTokenKind::Approver && !allow_approver {
            return Err(forbidden(
                "approver tokens may only call approved-change endpoints",
                "use a regular device token or --user token for this route, or run `board approved ...`",
            ));
        }
        // A dispatch agent holds a board's coordinator rights, so only its own
        // device's daemon (or the user) speaks for it.
        if let Some(owner) = agent.as_ref().and_then(AgentId::dispatch_device)
            && owner != name
            && kind != DeviceTokenKind::User
        {
            return Err(forbidden(
                format!(
                    "X-Board-Agent is device {owner}'s dispatch agent, but this token is device {name}'s"
                ),
                format!(
                    "act as your own agent; only device {owner}'s daemon acts as dispatch:{owner}"
                ),
            ));
        }
        // A non-user device token may not speak for (or re-register) an agent
        // registered on another device; `--user` tokens are exempt, and `--approver`
        // tokens (which are separate device identities stored in the user home) are
        // exempt on approved-change routes where `get_agent` requires a registered agent.
        if let (Some(agent_id), Some(owner_device)) = (agent.as_ref(), agent_device.as_ref())
            && owner_device != &name
            && kind == DeviceTokenKind::Device
        {
            return Err(cross_device_agent_forbidden(agent_id, owner_device, &name));
        }
        return Ok(Caller {
            role: Role::Device { name, kind },
            agent,
        });
    }
    if state.trusts_identity_header()
        && let Some(login) = header(&parts.headers, IDENTITY_HEADER)?
    {
        if state.is_user_login(login) {
            return Ok(Caller {
                role: Role::User,
                agent,
            });
        }
        return Err(forbidden(
            format!("Tailscale login {login:?} is not one of the server's users"),
            "add the login to `users` in the server config",
        ));
    }
    Err(unauthorized(
        "no credentials",
        "send Authorization: Bearer <device token> (run `board login`)",
    ))
}

impl FromRequestParts<AppState> for Caller {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self> {
        authenticate_parts(parts, state, false).await
    }
}

impl FromRequestParts<AppState> for ApprovedCaller {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self> {
        authenticate_parts(parts, state, true).await.map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device_caller(name: &str, kind: DeviceTokenKind, agent: Option<&str>) -> Caller {
        Caller {
            role: Role::Device {
                name: name.parse().unwrap(),
                kind,
            },
            agent: agent.map(|a| a.parse().unwrap()),
        }
    }

    #[test]
    fn actor_uses_device_identity_for_non_user_tokens_without_agent() {
        assert_eq!(
            device_caller("mac", DeviceTokenKind::Device, None).actor(),
            "device:mac"
        );
        assert_eq!(
            device_caller("approver-box", DeviceTokenKind::Approver, None).actor(),
            "device:approver-box"
        );
        assert_eq!(
            device_caller("mac", DeviceTokenKind::Device, Some("t3:alpha")).actor(),
            "t3:alpha"
        );
    }

    #[test]
    fn actor_returns_user_only_for_user_callers_without_agent() {
        assert_eq!(
            device_caller("phone", DeviceTokenKind::User, None).actor(),
            "user"
        );
        assert_eq!(
            device_caller("phone", DeviceTokenKind::User, Some("t3:alpha")).actor(),
            "t3:alpha"
        );
        assert_eq!(
            Caller {
                role: Role::User,
                agent: None,
            }
            .actor(),
            "user"
        );
        assert_eq!(
            Caller {
                role: Role::User,
                agent: Some("t3:alpha".parse().unwrap()),
            }
            .actor(),
            "t3:alpha"
        );
    }
}
