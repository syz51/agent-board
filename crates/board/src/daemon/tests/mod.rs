use super::*;
use crate::t3::T3Cli;
use board_proto::ApiError;
use reqwest::StatusCode;

mod backoffs;
mod build_cache;
mod drain_restart;
mod review_dispatch;
mod runs_and_loops;
mod usage;

fn server_err(status: StatusCode, code: ErrorCode) -> anyhow::Error {
    ServerError {
        status,
        error: ApiError {
            code,
            message: "boom".into(),
            next: None,
        },
    }
    .into()
}

/// Hermetic no-op `T3` double for pull-dispatch unit tests that register `FakeRunner`s
/// (avoids probing the host's real `t3` binary, which is absent on CI runners).
#[derive(Clone, Default)]
struct NoopT3;

impl T3 for NoopT3 {
    async fn start_thread(
        &self,
        _: &Path,
        _: &str,
        _: &str,
        _: Option<&crate::t3::NewWorktree>,
        _: Option<&crate::config::ThreadModel>,
    ) -> Result<String> {
        anyhow::bail!("unexpected T3 start_thread call in NoopT3 unit test")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        anyhow::bail!("unexpected T3 send call in NoopT3 unit test")
    }

    async fn interrupt(&self, _: &str) -> Result<()> {
        Ok(())
    }

    async fn thread_info(&self, _: &str) -> Result<Option<crate::t3::ThreadInfo>> {
        Ok(None)
    }

    async fn recent_messages(&self, _: &str) -> Result<Option<crate::t3::RecentMessages>> {
        Ok(None)
    }

    async fn thread_link(&self, _: &str) -> Result<Option<String>> {
        Ok(None)
    }

    async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<crate::t3::ListedThread>> {
        Ok(Vec::new())
    }

    async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
}

type UsageStubResponses = BTreeMap<(String, String), (StatusCode, serde_json::Value)>;

struct UsageStubServer {
    addr: std::net::SocketAddr,
    requests: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    bodies: std::sync::Arc<std::sync::Mutex<Vec<(String, String, serde_json::Value)>>>,
    responses: std::sync::Arc<std::sync::Mutex<UsageStubResponses>>,
    task: tokio::task::JoinHandle<()>,
}

impl UsageStubServer {
    async fn start() -> Self {
        use axum::{Router, extract::State, routing::any};
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct StubState {
            requests: Arc<Mutex<Vec<(String, String)>>>,
            bodies: Arc<Mutex<Vec<(String, String, serde_json::Value)>>>,
            responses: Arc<Mutex<UsageStubResponses>>,
        }

        async fn handler(
            State(state): State<StubState>,
            req: axum::extract::Request,
        ) -> (StatusCode, axum::Json<serde_json::Value>) {
            let key = (
                req.method().as_str().to_owned(),
                req.uri().path().to_owned(),
            );
            let bytes = axum::body::to_bytes(req.into_body(), 1024 * 1024)
                .await
                .unwrap_or_default();
            let parsed_body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
            state.requests.lock().unwrap().push(key.clone());
            state
                .bodies
                .lock()
                .unwrap()
                .push((key.0.clone(), key.1.clone(), parsed_body));
            if let Some((status, body)) = state.responses.lock().unwrap().get(&key).cloned() {
                (status, axum::Json(body))
            } else {
                (
                    StatusCode::NOT_FOUND,
                    axum::Json(serde_json::json!({ "code": "not_found", "message": "missing" })),
                )
            }
        }

        let state = StubState::default();
        let app = Router::new()
            .route("/{*path}", any(handler))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            addr,
            requests: state.requests,
            bodies: state.bodies,
            responses: state.responses,
            task,
        }
    }

    fn make_daemon(&self, home: &Home, cfg: Config, source: UsageSource) -> Daemon {
        self.make_daemon_with_t3(home, cfg, source, T3Cli::locate(None))
    }

    fn make_daemon_with_t3<T: T3 + 'static>(
        &self,
        home: &Home,
        mut cfg: Config,
        source: UsageSource,
        t3: T,
    ) -> Daemon {
        cfg.server = Some(format!("http://{}", self.addr));
        cfg.device = Some("test-mac".parse().unwrap());
        let client = Client::new(
            cfg.server.as_deref().unwrap(),
            "test-token".to_owned(),
            None,
            None,
        )
        .unwrap();
        let ctx = Ctx {
            home: home.clone(),
            config: cfg,
            device: "test-mac".parse().unwrap(),
            repo: crate::identity::RepoInfo::default(),
            known: None,
            client,
        };
        let mut daemon = Daemon::new(ctx, t3);
        daemon.usage_source = source;
        daemon
    }
}

impl Drop for UsageStubServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
