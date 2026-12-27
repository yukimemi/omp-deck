//! HTTP layer. Collab link URLs are secrets that only ever appear in a
//! fresh Location header. Direct chat state lives in the RPC session manager.

use crate::direct::{DirectError, DirectSessions, Target};
use crate::model::Host;
use crate::omp::{Access, Omp, OmpError, resume_target};
use crate::remote;
use crate::repos;
use crate::sessions;
use crate::update::{RealUpdater, SelfUpdater, UpdateStatus};
use crate::view;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, FromRef, Path, Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware,
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post},
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{borrow::Cow, path::PathBuf};
use tokio::sync::watch;

type Shared = Arc<dyn Omp>;

#[derive(Default)]
pub struct Catalog {
    // Serialize discovery, but let launches read the last complete catalog.
    discovery: tokio::sync::Mutex<()>,
    snapshot: tokio::sync::RwLock<Snapshot>,
}

#[derive(Default)]
struct Snapshot {
    models: std::collections::BTreeSet<String>,
    checked: Option<std::time::Instant>,
    failed: bool,
}

impl Snapshot {
    fn fresh(&self) -> bool {
        let ttl = if self.failed { 30 } else { 300 };
        self.checked.is_some_and(|t| t.elapsed().as_secs() < ttl)
    }
}

impl Catalog {
    async fn load(
        &self,
        omp: &dyn Omp,
        refresh: bool,
    ) -> tokio::sync::RwLockReadGuard<'_, Snapshot> {
        let _guard = if refresh {
            self.discovery.lock().await
        } else {
            let snapshot = self.snapshot.read().await;
            if snapshot.fresh() {
                return snapshot;
            }
            match self.discovery.try_lock() {
                Ok(guard) => guard,
                Err(_) if snapshot.checked.is_some() => return snapshot,
                Err(_) => {
                    drop(snapshot);
                    self.discovery.lock().await
                }
            }
        };
        if refresh || !self.snapshot.read().await.fresh() {
            let result = omp
                .models(refresh)
                .await
                .map(|models| models.into_iter().collect());
            let mut snapshot = self.snapshot.write().await;
            snapshot.failed = result.is_err();
            if let Ok(models) = result {
                snapshot.models = models;
            }
            snapshot.checked = Some(std::time::Instant::now());
        }
        self.snapshot.read().await
    }
}

pub struct Launcher {
    pub repos: repos::Cache,
    /// GitHub repositories not checked out locally, and the clone flow.
    pub remote: remote::Remote,
    pub models: Vec<String>,
    pub catalog: Catalog,
    /// Root of `omp`'s own session log (`<dir>/sessions`), `None` if it could
    /// not be resolved -- then no repo ever has past sessions to offer.
    pub sessions_root: Option<PathBuf>,
    /// `$HOME`, used to decode the directory name `omp` derives from a cwd.
    pub home: Option<PathBuf>,
}

#[derive(Clone)]
pub struct AppState {
    pub omp: Shared,
    pub launcher: Arc<Launcher>,
    pub updater: Arc<dyn SelfUpdater>,
    pub restart_tx: watch::Sender<bool>,
    /// Guards against a second `/api/self-update` press while an install is
    /// already running -- an install replaces the on-disk binary and then
    /// restarts the process, so two overlapping ones would race each other.
    pub update_in_progress: Arc<AtomicBool>,
    pub direct: Arc<DirectSessions>,
}

impl FromRef<AppState> for Shared {
    fn from_ref(state: &AppState) -> Self {
        state.omp.clone()
    }
}

/// Builds the router with the real `SelfUpdater` and a throwaway restart
/// channel nobody is watching -- for callers (tests, and any future use that
/// doesn't care about self-update) that don't need to observe or trigger it.
/// `omp-deck serve` uses [`router_with_updater`] directly so it can await the
/// restart signal itself.
pub fn router(omp: Arc<dyn Omp>, launcher: Arc<Launcher>) -> Router {
    let (restart_tx, _restart_rx) = watch::channel(false);
    router_with_updater(omp, launcher, Arc::new(RealUpdater::new()), restart_tx)
}

pub fn router_with_updater(
    omp: Arc<dyn Omp>,
    launcher: Arc<Launcher>,
    updater: Arc<dyn SelfUpdater>,
    restart_tx: watch::Sender<bool>,
) -> Router {
    router_for(AppState {
        omp,
        launcher,
        updater,
        restart_tx,
        update_in_progress: Arc::new(AtomicBool::new(false)),
        direct: Arc::new(DirectSessions::default()),
    })
}

fn router_for(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/hosts", get(api_hosts))
        .route("/api/repos", get(api_repos))
        .route("/api/models", get(api_models).post(refresh_models))
        .route("/api/sessions", post(api_start))
        .route("/api/sessions/{instance_id}", delete(api_stop))
        .route("/api/direct", get(api_direct_list).post(api_direct_start))
        .route("/api/direct/{id}/collab", post(api_direct_to_collab))
        .route(
            "/api/sessions/{instance_id}/direct",
            post(api_session_to_direct),
        )
        .route("/direct/{id}", get(direct_page))
        .route("/assets/direct-markdown.js", get(direct_markdown))
        .route("/api/direct/{id}", delete(api_direct_close))
        .route("/api/direct/{id}/events", get(api_direct_events))
        .route(
            "/api/direct/{id}/command",
            post(api_direct_command).layer(DefaultBodyLimit::max(20 * 1024 * 1024)),
        )
        .route("/api/sessions/{instance_id}/resume", post(api_resume))
        .route("/api/repos/{path}/sessions", get(api_repo_sessions))
        .route(
            "/api/repos/{path}/sessions/resume",
            post(api_repo_sessions_resume),
        )
        .route("/api/past-sessions", get(api_past_sessions))
        .route("/api/past-sessions/resume", post(api_past_sessions_resume))
        .route("/api/update", get(api_update))
        .route("/api/update/check", post(api_update_check))
        .route("/api/self-update", post(api_self_update))
        .route("/go/{instance_id}/{kind}", get(go))
        .layer(middleware::map_response(harden))
        .with_state(state)
}

/// How long the picker waits for the first `gh` listing before showing local
/// checkouts alone.
const FIRST_LISTING_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

const NO_ROOTS_HINT: &str = "No repository roots configured. Add [repos] roots = [\"...\"] to      the omp-deck config file (see the README).";

impl FromRef<AppState> for Arc<Launcher> {
    fn from_ref(state: &AppState) -> Self {
        state.launcher.clone()
    }
}

async fn api_repos(State(l): State<Arc<Launcher>>) -> Response {
    let local = l.repos.get().await;
    // Remote candidates are only useful (cloneable) when a root is configured.
    // `pending`: the first listing is still running, so the page should ask again.
    let (remote, pending) = if l.repos.has_roots() {
        match l.remote.get_within(FIRST_LISTING_WAIT).await {
            Some(names) => (names, false),
            None => (Default::default(), true),
        }
    } else {
        (Default::default(), false)
    };
    let repos = remote::merge(&local, &remote);
    let hint = (!l.repos.has_roots()).then_some(NO_ROOTS_HINT);
    Json(json!({ "repos": repos, "hint": hint, "pending": pending })).into_response()
}

async fn api_models(State(state): State<AppState>) -> Response {
    model_choices(state, false).await
}

async fn refresh_models(State(state): State<AppState>, Json(()): Json<()>) -> Response {
    model_choices(state, true).await
}

async fn model_choices(state: AppState, refresh: bool) -> Response {
    let l = state.launcher;
    let cache = l.catalog.load(state.omp.as_ref(), refresh).await;
    let models: Vec<_> = l
        .models
        .iter()
        .chain(cache.models.iter().filter(|m| !l.models.contains(m)))
        .collect();
    Json(json!({ "models": models, "favorites": l.models.len(), "failed": cache.failed }))
        .into_response()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRequest {
    /// A checkout the scan listed. Exclusive with `remote`.
    #[serde(default)]
    path: Option<String>,
    /// `owner/repo` of a remote-only GitHub repository to clone first.
    #[serde(default)]
    remote: Option<String>,
    #[serde(default)]
    model: Option<String>,
}

enum LaunchError {
    Invalid(StatusCode, &'static str),
    Clone(String),
}

impl IntoResponse for LaunchError {
    fn into_response(self) -> Response {
        match self {
            Self::Invalid(status, message) => plain(status, message),
            Self::Clone(error) => {
                (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response()
            }
        }
    }
}

async fn launch_target(
    l: &Launcher,
    omp: &dyn Omp,
    req: StartRequest,
) -> Result<(String, Option<String>), LaunchError> {
    // Only ever start omp in a checkout the scan itself just listed (or one
    // cloned from a repository gh just listed), with a favorite or catalog model;
    // the values passed on are ours, not the request's.
    let model = match req.model.as_deref() {
        None | Some("") => None,
        Some(m)
            if l.models.iter().any(|c| c == m)
                || l.catalog.load(omp, false).await.models.contains(m) =>
        {
            Some(m.to_owned())
        }
        Some(_) => {
            return Err(LaunchError::Invalid(
                StatusCode::BAD_REQUEST,
                "unknown model",
            ));
        }
    };
    let cwd = match (req.path, req.remote) {
        (Some(path), None) => {
            let repos = l.repos.get().await;
            let Some(repo) = repos.iter().find(|r| r.path == path) else {
                return Err(LaunchError::Invalid(
                    StatusCode::NOT_FOUND,
                    "not a known checkout",
                ));
            };
            repo.path.clone()
        }
        (None, Some(name)) => {
            if remote::split_name(&name).is_none() {
                return Err(LaunchError::Invalid(
                    StatusCode::BAD_REQUEST,
                    "invalid repository name",
                ));
            }
            if !l.remote.get().await.contains(&name) {
                return Err(LaunchError::Invalid(
                    StatusCode::NOT_FOUND,
                    "not a known remote repository",
                ));
            }
            if !l.repos.has_roots() {
                return Err(LaunchError::Invalid(StatusCode::BAD_REQUEST, NO_ROOTS_HINT));
            }
            match l
                .remote
                .ensure_checkout(l.repos.roots(), &name, &l.repos)
                .await
            {
                Ok(path) => path,
                Err(e) => return Err(LaunchError::Clone(e)),
            }
        }
        _ => {
            return Err(LaunchError::Invalid(
                StatusCode::BAD_REQUEST,
                "give exactly one of path and remote",
            ));
        }
    };
    Ok((cwd, model))
}

async fn api_start(
    State(omp): State<Shared>,
    State(l): State<Arc<Launcher>>,
    Json(req): Json<StartRequest>,
) -> Response {
    let (cwd, model) = match launch_target(&l, omp.as_ref(), req).await {
        Ok(target) => target,
        Err(error) => return error.into_response(),
    };
    match omp
        .start(std::path::Path::new(&cwd), model.as_deref())
        .await
    {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "started": true }))).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectStartRequest {
    path: Option<String>,
    remote: Option<String>,
    model: Option<String>,
    resume: Option<String>,
}

async fn api_direct_start(
    State(state): State<AppState>,
    Json(req): Json<DirectStartRequest>,
) -> Response {
    let (cwd, model) = if let Some(id) = &req.resume {
        if req.remote.is_some() || req.model.is_some() {
            return plain(
                StatusCode::BAD_REQUEST,
                "resume restores the saved model and directory",
            );
        }
        let Some(root) = state.launcher.sessions_root.clone() else {
            return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
        };
        let cwd = if let Some(path) = req.path {
            let repos = state.launcher.repos.get().await;
            let Some(repo) = repos.iter().find(|r| r.path == path) else {
                return plain(StatusCode::NOT_FOUND, "not a known checkout");
            };
            let home = state.launcher.home.clone();
            let cwd = repo.path.clone();
            let wanted = id.clone();
            let found = tokio::task::spawn_blocking(move || {
                sessions::list(&root, home.as_deref(), std::path::Path::new(&cwd))
                    .iter()
                    .any(|entry| entry.session_id == wanted)
            })
            .await
            .unwrap_or(false);
            if !found {
                return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
            }
            repo.path.clone()
        } else {
            let id = id.clone();
            let found = tokio::task::spawn_blocking(move || sessions::find_past(&root, &id))
                .await
                .unwrap_or_default();
            let Some(found) = found else {
                return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
            };
            found.cwd
        };
        (cwd, None)
    } else {
        match launch_target(
            &state.launcher,
            state.omp.as_ref(),
            StartRequest {
                path: req.path,
                remote: req.remote,
                model: req.model,
            },
        )
        .await
        {
            Ok(target) => target,
            Err(error) => return error.into_response(),
        }
    };
    let child = match state.omp.spawn_direct(
        std::path::Path::new(&cwd),
        model.as_deref(),
        req.resume.as_deref(),
    ) {
        Ok(child) => child,
        Err(e) => return plain(StatusCode::BAD_GATEWAY, &e.to_string()),
    };
    match state.direct.start(child, cwd, model) {
        Ok(id) => (StatusCode::ACCEPTED, Json(json!({ "id": id }))).into_response(),
        Err(e) => plain(StatusCode::BAD_GATEWAY, &e),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectPageQuery {
    session_id: Option<String>,
}

async fn direct_page(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<DirectPageQuery>,
) -> Response {
    const PAGE: &str = include_str!("direct.html");
    let page = if let Some(expected) = query.session_id {
        match state.direct.pin(&id, &expected) {
            Ok(generation) => Cow::Owned(PAGE.replacen(
                r#"<meta name="direct-generation" content="">"#,
                &format!(r#"<meta name="direct-generation" content="{generation}">"#),
                1,
            )),
            Err(error) => return direct_error(error),
        }
    } else if state.direct.exists(&id) {
        Cow::Borrowed(PAGE)
    } else {
        return plain(StatusCode::NOT_FOUND, "no such Direct session");
    };
    (
        [(header::CONTENT_SECURITY_POLICY, "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")],
        Html(page),
    ).into_response()
}

async fn direct_markdown() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        concat!(
            include_str!("vendor/markdown-it.min.js"),
            "\n",
            include_str!("vendor/highlight.min.js"),
            "\n",
            include_str!("direct-markdown.js"),
        ),
    )
}

async fn api_direct_list(State(state): State<AppState>) -> Response {
    let sessions: Vec<_> = state
        .direct
        .list()
        .into_iter()
        .filter(|session| session.alive && session.ready)
        .filter_map(|session| Some(json!({ "id": session.id, "sessionId": session.session_id? })))
        .collect();
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "version": 1,
            "sessions": sessions,
            "capabilities": { "pinnedDirectPage": true },
        })),
    )
        .into_response()
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectCursor {
    #[serde(default)]
    after: u64,
    session_id: Option<String>,
    generation: Option<u64>,
}

impl DirectCursor {
    fn target(&self) -> Result<Target<'_>, DirectError> {
        match (self.session_id.as_deref(), self.generation) {
            (Some(id), Some(generation)) => Ok(Target::Pinned(id, generation)),
            (Some(id), None) => Ok(Target::Session(id)),
            (None, None) => Ok(Target::Any),
            (None, Some(_)) => Err(DirectError::Invalid("generation requires sessionId".into())),
        }
    }
}

async fn api_direct_events(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(cursor): Query<DirectCursor>,
) -> Response {
    let target = match cursor.target() {
        Ok(target) => target,
        Err(error) => return direct_error(error),
    };
    match state.direct.events_for(&id, cursor.after, target) {
        Ok(events) => Json(events).into_response(),
        Err(e) => direct_error(e),
    }
}

fn direct_error(error: DirectError) -> Response {
    let status = match &error {
        DirectError::NotFound => StatusCode::NOT_FOUND,
        DirectError::ConversationChanged => StatusCode::PRECONDITION_FAILED,
        DirectError::Invalid(_) => StatusCode::BAD_REQUEST,
        DirectError::Unavailable(_) => StatusCode::BAD_GATEWAY,
        DirectError::Busy(_) => StatusCode::CONFLICT,
    };
    plain(status, &error.to_string())
}

async fn api_direct_command(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(target): Query<DirectCursor>,
    Json(command): Json<serde_json::Value>,
) -> Response {
    let target = match target.target() {
        Ok(target) => target,
        Err(error) => return direct_error(error),
    };
    match state.direct.send_for(&id, command, target).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(e) => direct_error(e),
    }
}

async fn api_direct_close(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<DirectCursor>,
) -> Response {
    let target = match query.target() {
        Ok(target) => target,
        Err(error) => return direct_error(error),
    };
    if let Err(e) = state.direct.confirm(&id, target).await {
        return direct_error(e);
    }
    match state.direct.close_for(&id, target).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(e) => direct_error(e),
    }
}

async fn api_stop(State(omp): State<Shared>, Path(instance_id): Path<String>) -> Response {
    // Only ever kill a pid omp itself just reported for this instance id,
    // never one taken from the request.
    let hosts: Vec<Host> = match omp.list().await {
        Ok(h) => h,
        Err(e) => return plain(StatusCode::BAD_GATEWAY, &e.to_string()),
    };
    let Some(host) = hosts.iter().find(|h| h.instance_id == instance_id) else {
        return plain(StatusCode::NOT_FOUND, "no such live omp session");
    };
    let Some(pid) = host.pid else {
        return plain(
            StatusCode::BAD_GATEWAY,
            "omp did not report a pid for this session",
        );
    };
    match omp.stop(pid).await {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "stopped": true }))).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn api_resume(State(omp): State<Shared>, Path(instance_id): Path<String>) -> Response {
    // Same rule as api_stop and go: only ever act on a pid/cwd/session id
    // omp itself just reported for this instance id, never the request's.
    let hosts: Vec<Host> = match omp.list().await {
        Ok(h) => h,
        Err(e) => return plain(StatusCode::BAD_GATEWAY, &e.to_string()),
    };
    let Some(host) = hosts.iter().find(|h| h.instance_id == instance_id) else {
        return plain(StatusCode::NOT_FOUND, "no such live omp session");
    };
    let target = match resume_target(host) {
        Ok(t) => t,
        Err(msg) => return plain(StatusCode::BAD_GATEWAY, msg),
    };
    if let Err(e) = omp.stop(target.pid).await {
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }
    match omp
        .resume(std::path::Path::new(&target.cwd), &target.session_id)
        .await
    {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "resumed": true }))).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("stopped, but could not restart: {e}") })),
        )
            .into_response(),
    }
}

/// Collab -> Direct: stop the listed process, then reopen the same omp session
/// under the deck's own RPC child. Same rule as `api_resume`: pid, cwd and
/// session id come from what omp just reported for this instance. A turn in
/// flight (or a pending dialog) refuses the switch rather than interrupting it.
async fn api_session_to_direct(
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
) -> Response {
    let hosts: Vec<Host> = match state.omp.list().await {
        Ok(h) => h,
        Err(e) => return plain(StatusCode::BAD_GATEWAY, &e.to_string()),
    };
    let Some(host) = hosts.iter().find(|h| h.instance_id == instance_id) else {
        return plain(StatusCode::NOT_FOUND, "no such live omp session");
    };
    if host.busy || host.input_required {
        return plain(
            StatusCode::CONFLICT,
            "Session is busy; wait until it is idle",
        );
    }
    let target = match resume_target(host) {
        Ok(t) => t,
        Err(msg) => return plain(StatusCode::BAD_GATEWAY, msg),
    };
    if let Err(e) = state.omp.stop(target.pid).await {
        return plain(StatusCode::BAD_GATEWAY, &e.to_string());
    }
    let child = match state.omp.spawn_direct(
        std::path::Path::new(&target.cwd),
        None,
        Some(&target.session_id),
    ) {
        Ok(child) => child,
        Err(e) => {
            return plain(
                StatusCode::BAD_GATEWAY,
                &format!("stopped, but could not start Direct: {e}"),
            );
        }
    };
    match state.direct.start(child, target.cwd, None) {
        Ok(id) => (StatusCode::ACCEPTED, Json(json!({ "id": id }))).into_response(),
        Err(e) => plain(
            StatusCode::BAD_GATEWAY,
            &format!("stopped, but could not start Direct: {e}"),
        ),
    }
}

/// Direct -> Collab: close the RPC child once it is idle and its omp session id
/// is known, then reopen that session as an ordinary omp process.
async fn api_direct_to_collab(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<DirectCursor>,
) -> Response {
    let guard = match query.target() {
        Ok(target) => target,
        Err(e) => return direct_error(e),
    };
    if let Err(e) = state.direct.confirm(&id, guard).await {
        return direct_error(e);
    }
    let target = match state.direct.prepare_switch_for(&id, guard) {
        Ok(target) => target,
        Err(e) => return direct_error(e),
    };
    if let Err(e) = state.direct.close(&id).await {
        return direct_error(e);
    }
    match state
        .omp
        .resume(std::path::Path::new(&target.path), &target.session_id)
        .await
    {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "resumed": true }))).into_response(),
        Err(e) => plain(
            StatusCode::BAD_GATEWAY,
            &format!("closed Direct, but could not start Collab: {e}"),
        ),
    }
}

async fn api_repo_sessions(State(l): State<Arc<Launcher>>, Path(path): Path<String>) -> Response {
    // Same rule as api_start: only ever scan for a checkout the scan itself
    // just listed, never a path taken straight from the request.
    let repos = l.repos.get().await;
    let Some(repo) = repos.iter().find(|r| r.path == path) else {
        return plain(StatusCode::NOT_FOUND, "not a known checkout");
    };
    let Some(root) = &l.sessions_root else {
        return Json(json!({ "sessions": [] })).into_response();
    };
    let entries = sessions::list(root, l.home.as_deref(), std::path::Path::new(&repo.path));
    let entries: Vec<_> = entries
        .iter()
        .map(|entry| {
            let mut value = serde_json::to_value(entry).expect("SessionEntry serializes to JSON");
            value["displayTitle"] = json!(display_title(entry));
            value
        })
        .collect();
    Json(json!({ "sessions": entries })).into_response()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ResumeSessionRequest {
    session_id: String,
}

async fn api_repo_sessions_resume(
    State(omp): State<Shared>,
    State(l): State<Arc<Launcher>>,
    Path(path): Path<String>,
    Json(req): Json<ResumeSessionRequest>,
) -> Response {
    let repos = l.repos.get().await;
    let Some(repo) = repos.iter().find(|r| r.path == path) else {
        return plain(StatusCode::NOT_FOUND, "not a known checkout");
    };
    let Some(root) = &l.sessions_root else {
        return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
    };
    // Re-scan rather than trust anything cached: a session whose lock got
    // held (or that vanished) between listing and resuming must not be resumed.
    let entries = sessions::list(root, l.home.as_deref(), std::path::Path::new(&repo.path));
    if !entries.iter().any(|e| e.session_id == req.session_id) {
        return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
    }
    match omp
        .resume(std::path::Path::new(&repo.path), &req.session_id)
        .await
    {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "resumed": true }))).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// How many past sessions the cross-repo list offers: enough to reach back
/// weeks, small enough that the page and the file reads stay cheap.
const PAST_SESSIONS_LIMIT: usize = 500;

/// `display_title` of a past session: the title without terminal icon
/// glyphs, or the id when nothing is left.
fn display_title(entry: &sessions::SessionEntry) -> &str {
    let title = view::browser_title(&entry.title);
    if title.is_empty() {
        &entry.session_id
    } else {
        title
    }
}

async fn api_past_sessions(State(l): State<Arc<Launcher>>) -> Response {
    let Some(root) = l.sessions_root.clone() else {
        return Json(json!({ "sessions": [] })).into_response();
    };
    let found = tokio::task::spawn_blocking(move || sessions::list_all(&root, PAST_SESSIONS_LIMIT))
        .await
        .unwrap_or_default();
    let entries: Vec<_> = found
        .iter()
        .map(|s| {
            let mut value = serde_json::to_value(s).expect("PastSession serializes to JSON");
            value["displayTitle"] = json!(display_title(&s.entry));
            value
        })
        .collect();
    Json(json!({ "sessions": entries })).into_response()
}

async fn api_past_sessions_resume(
    State(omp): State<Shared>,
    State(l): State<Arc<Launcher>>,
    Json(req): Json<ResumeSessionRequest>,
) -> Response {
    let Some(root) = l.sessions_root.clone() else {
        return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
    };
    // The cwd comes from the session's own on-disk record, found by a fresh
    // scan, never from the request: only an id is accepted.
    let id = req.session_id;
    let found = tokio::task::spawn_blocking(move || sessions::find_past(&root, &id))
        .await
        .unwrap_or_default();
    let Some(found) = found else {
        return plain(StatusCode::NOT_FOUND, "no resumable session with that id");
    };
    match omp
        .resume(std::path::Path::new(&found.cwd), &found.entry.session_id)
        .await
    {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({ "resumed": true }))).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

fn update_json(status: UpdateStatus, disabled: bool) -> Response {
    Json(json!({
        "available": status.latest.is_some(),
        "to": status.latest.map(|release| release.tag_name),
        "disabled": disabled,
        "error": status.error,
    }))
    .into_response()
}

async fn api_update(State(state): State<AppState>) -> Response {
    if state.updater.disabled() {
        return update_json(UpdateStatus::default(), true);
    }
    update_json(state.updater.known_update().await, false)
}

async fn api_update_check(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // Browsers cannot send this header cross-origin without a CORS preflight;
    // this router grants no CORS permissions. Form POSTs cannot trigger a check.
    if headers
        .get("x-omp-deck-action")
        .and_then(|h| h.to_str().ok())
        != Some("check-update")
    {
        return plain(StatusCode::FORBIDDEN, "missing update check header");
    }
    if state.updater.disabled() {
        return plain(
            StatusCode::FORBIDDEN,
            "self-update disabled (OMP_DECK_NO_AUTOUPDATE)",
        );
    }
    match state.updater.check_update().await {
        Ok(latest) => update_json(Ok(latest).into(), false),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": error }))).into_response(),
    }
}

/// Checks for a newer release and, if there is one, installs it and hands
/// the dashboard over to a fresh successor process.
///
/// Order is the whole design, and it is enforced across two places: this
/// handler answers 202 and fires the install off in the background (never
/// blocking the response on it), so the reply reaches the caller before
/// anything about this process changes; installing then flips `restart_tx`,
/// which is what `main.rs::serve` is waiting on to stop `axum::serve`'s
/// graceful shutdown -- only once that future returns is the `TcpListener`
/// actually dropped, and only then does `main.rs` spawn the successor and
/// let this process exit. Spawning the successor any earlier would race it
/// against this process for the port.
async fn api_self_update(State(state): State<AppState>) -> Response {
    if state.updater.disabled() {
        return plain(
            StatusCode::FORBIDDEN,
            "self-update disabled (OMP_DECK_NO_AUTOUPDATE)",
        );
    }
    if state.update_in_progress.swap(true, Ordering::SeqCst) {
        return plain(StatusCode::CONFLICT, "self-update already in progress");
    }
    let latest = match state.updater.newer_release().await {
        Ok(latest) => latest,
        Err(e) => {
            state.update_in_progress.store(false, Ordering::SeqCst);
            return plain(StatusCode::BAD_GATEWAY, &e);
        }
    };
    let Some(latest) = latest else {
        // Already up to date: restarting now would only drop every open
        // connection for nothing, so this is the end of the road.
        state.update_in_progress.store(false, Ordering::SeqCst);
        return Json(json!({ "updated": false })).into_response();
    };
    let updater = state.updater.clone();
    let restart_tx = state.restart_tx.clone();
    let in_progress = state.update_in_progress.clone();
    tokio::spawn(async move {
        if let Err(e) = updater.install().await {
            eprintln!("omp-deck: self-update failed: {e}");
            in_progress.store(false, Ordering::SeqCst);
            return;
        }
        let _ = restart_tx.send(true);
    });
    (
        StatusCode::ACCEPTED,
        Json(json!({ "updated": true, "tag": latest.tag_name })),
    )
        .into_response()
}

async fn harden(mut res: Response) -> Response {
    let h = res.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("no-referrer"),
    );
    res
}

async fn index(State(state): State<AppState>) -> Response {
    match state.omp.list().await {
        Ok(hosts) => Html(view::render_page(
            &hosts,
            &state.direct.list(),
            crate::now_ms(),
        ))
        .into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Html(view::render_error(&e.to_string(), &state.direct.list())),
        )
            .into_response(),
    }
}

async fn api_hosts(State(omp): State<Shared>) -> Response {
    match omp.list().await {
        Ok(hosts) => Json(json!({ "version": 1, "hosts": hosts })).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

fn plain(status: StatusCode, msg: &str) -> Response {
    (status, msg.to_string()).into_response()
}

async fn go(
    State(omp): State<Shared>,
    Path((instance_id, kind)): Path<(String, String)>,
) -> Response {
    let access = match kind.as_str() {
        "view" => Access::View,
        "control" => Access::Control,
        _ => return plain(StatusCode::NOT_FOUND, "unknown link kind"),
    };
    let hosts: Vec<Host> = match omp.list().await {
        Ok(h) => h,
        Err(e) => return plain(StatusCode::BAD_GATEWAY, &e.to_string()),
    };
    // Only ever hand omp a value that omp itself just reported.
    let Some(host) = hosts.iter().find(|h| h.instance_id == instance_id) else {
        return plain(StatusCode::NOT_FOUND, "no such live omp session");
    };
    let url = match omp.link(&host.instance_id, access).await {
        Ok(url) => url,
        Err(e @ (OmpError::Exit { .. } | OmpError::Parse(_))) => {
            // The session may have restarted between list and link.
            return plain(StatusCode::BAD_GATEWAY, &format!("could not get link: {e}"));
        }
        Err(e) => return plain(StatusCode::BAD_GATEWAY, &e.to_string()),
    };
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        return plain(StatusCode::BAD_GATEWAY, "omp returned an unexpected link");
    }
    match HeaderValue::from_str(&url) {
        Ok(location) => (StatusCode::FOUND, [(header::LOCATION, location)]).into_response(),
        Err(_) => plain(StatusCode::BAD_GATEWAY, "omp returned an unusable link"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::parse_hosts;
    use async_trait::async_trait;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use kaishin::LatestRelease;
    use parking_lot::Mutex;
    use tower::ServiceExt;

    const FIXTURE: &str = include_str!("../tests/fixtures/hosts.json");
    const SECRET: &str = "https://my.omp.sh/#secret-room-key";

    struct FakeOmp {
        hosts: Result<Vec<Host>, String>,
        links: Mutex<Vec<(String, Access)>>,
        starts: Mutex<Vec<(std::path::PathBuf, Option<String>)>>,
        start_error: Option<String>,
        stops: Mutex<Vec<u32>>,
        stop_error: Option<String>,
        resumes: Mutex<Vec<(std::path::PathBuf, String)>>,
        resume_error: Option<String>,
        /// Records "stop"/"resume" in call order, so tests can pin that a
        /// resume request stops the old process before starting a new one.
        calls: Mutex<Vec<&'static str>>,
    }

    impl FakeOmp {
        fn new(hosts: Result<Vec<Host>, String>) -> Arc<Self> {
            Arc::new(Self {
                hosts,
                links: Mutex::new(Vec::new()),
                starts: Mutex::new(Vec::new()),
                start_error: None,
                stops: Mutex::new(Vec::new()),
                stop_error: None,
                resumes: Mutex::new(Vec::new()),
                resume_error: None,
                calls: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl Omp for FakeOmp {
        async fn models(&self, refresh: bool) -> Result<Vec<String>, OmpError> {
            self.hosts.as_ref().map_err(|_| OmpError::Timeout)?;
            Ok(vec![if refresh { "test/new" } else { "test/old" }.into()])
        }
        async fn list(&self) -> Result<Vec<Host>, OmpError> {
            self.hosts.clone().map_err(|stderr| OmpError::Exit {
                code: Some(1),
                stderr,
            })
        }
        async fn link(&self, instance_id: &str, access: Access) -> Result<String, OmpError> {
            self.links.lock().push((instance_id.to_string(), access));
            Ok(SECRET.to_string())
        }
        async fn start(&self, cwd: &std::path::Path, model: Option<&str>) -> Result<(), OmpError> {
            if let Some(stderr) = &self.start_error {
                return Err(OmpError::Exit {
                    code: Some(3),
                    stderr: stderr.clone(),
                });
            }
            self.starts
                .lock()
                .push((cwd.to_path_buf(), model.map(String::from)));
            Ok(())
        }
        async fn stop(&self, pid: u32) -> Result<(), OmpError> {
            self.calls.lock().push("stop");
            if let Some(stderr) = &self.stop_error {
                return Err(OmpError::Exit {
                    code: Some(4),
                    stderr: stderr.clone(),
                });
            }
            self.stops.lock().push(pid);
            Ok(())
        }
        async fn resume(&self, cwd: &std::path::Path, session_id: &str) -> Result<(), OmpError> {
            self.calls.lock().push("resume");
            if let Some(stderr) = &self.resume_error {
                return Err(OmpError::Exit {
                    code: Some(5),
                    stderr: stderr.clone(),
                });
            }
            self.resumes
                .lock()
                .push((cwd.to_path_buf(), session_id.to_string()));
            Ok(())
        }
        fn spawn_direct(
            &self,
            _cwd: &std::path::Path,
            _model: Option<&str>,
            _resume: Option<&str>,
        ) -> Result<tokio::process::Child, OmpError> {
            self.calls.lock().push("direct");
            Err(OmpError::Spawn("Direct launch unavailable".into()))
        }
    }

    struct FakeUpdater {
        disabled: bool,
        newer: Result<Option<LatestRelease>, String>,
        install_result: Result<(), String>,
        known: Result<Option<LatestRelease>, String>,
        known_calls: Mutex<u32>,
        newer_calls: Mutex<u32>,
        installs: Mutex<u32>,
    }

    impl FakeUpdater {
        fn new(disabled: bool, newer: Result<Option<LatestRelease>, String>) -> Arc<Self> {
            Arc::new(Self {
                disabled,
                known: newer.clone(),
                newer,
                known_calls: Mutex::new(0),
                install_result: Ok(()),
                newer_calls: Mutex::new(0),
                installs: Mutex::new(0),
            })
        }
    }

    #[async_trait]
    impl SelfUpdater for FakeUpdater {
        fn disabled(&self) -> bool {
            self.disabled
        }
        async fn newer_release(&self) -> Result<Option<LatestRelease>, String> {
            *self.newer_calls.lock() += 1;
            self.newer.clone()
        }
        async fn known_update(&self) -> UpdateStatus {
            *self.known_calls.lock() += 1;
            self.known.clone().into()
        }
        async fn check_update(&self) -> Result<Option<LatestRelease>, String> {
            self.newer_release().await
        }
        async fn install(&self) -> Result<(), String> {
            *self.installs.lock() += 1;
            self.install_result.clone()
        }
    }

    fn release(tag: &str) -> LatestRelease {
        LatestRelease {
            tag_name: tag.to_string(),
            html_url: String::new(),
        }
    }

    fn remote_of(gh: Arc<remote::fake::FakeGitHub>) -> remote::Remote {
        let d = std::time::Duration::from_secs(60);
        remote::Remote::new(gh, d, d)
    }

    fn no_remote() -> remote::Remote {
        remote_of(remote::fake::FakeGitHub::new(Err("no gh".into())))
    }

    fn launcher(roots: Vec<std::path::PathBuf>, models: &[&str]) -> Arc<Launcher> {
        Arc::new(Launcher {
            repos: repos::Cache::new(roots, std::time::Duration::from_secs(30)),
            remote: no_remote(),
            models: models.iter().map(|m| m.to_string()).collect(),
            catalog: Default::default(),
            sessions_root: None,
            home: None,
        })
    }

    /// A launcher whose sessions root/home are wired to a tempdir sessions
    /// layout, for the past-sessions endpoints.
    fn launcher_with_sessions(
        roots: Vec<std::path::PathBuf>,
        sessions_root: std::path::PathBuf,
        home: std::path::PathBuf,
    ) -> Arc<Launcher> {
        Arc::new(Launcher {
            repos: repos::Cache::new(roots, std::time::Duration::from_secs(30)),
            remote: no_remote(),
            models: Vec::new(),
            catalog: Default::default(),
            sessions_root: Some(sessions_root),
            home: Some(home),
        })
    }

    async fn get_path(
        omp: &Arc<FakeOmp>,
        path: &str,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let app = router(omp.clone(), launcher(Vec::new(), &[]));
        let res = app
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let (parts, body) = res.into_parts();
        let bytes = to_bytes(body, usize::MAX).await.unwrap();
        (
            parts.status,
            parts.headers,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }

    fn fixture() -> Arc<FakeOmp> {
        FakeOmp::new(Ok(parse_hosts(FIXTURE).unwrap()))
    }

    #[tokio::test]
    async fn index_and_api_never_contain_link_urls() {
        let omp = fixture();
        for path in ["/", "/api/hosts"] {
            let (status, _, body) = get_path(&omp, path).await;
            assert_eq!(status, StatusCode::OK);
            assert!(!body.contains(SECRET), "{path}");
            assert!(!body.contains("my.omp.sh"), "{path}");
        }
        assert!(omp.links.lock().is_empty());
    }

    #[tokio::test]
    async fn api_lists_hosts_as_json() {
        let (_, headers, body) = get_path(&fixture(), "/api/hosts").await;
        assert!(
            headers[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("application/json")
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["hosts"].as_array().unwrap().len(), 2);
        assert_eq!(v["hosts"][0]["instanceId"], "inst-aaa");
    }

    #[tokio::test]
    async fn responses_are_not_cacheable_and_send_no_referrer() {
        let omp = fixture();
        for path in ["/", "/api/hosts", "/go/inst-aaa/view", "/go/nope/view"] {
            let (_, headers, _) = get_path(&omp, path).await;
            assert_eq!(headers[header::CACHE_CONTROL], "no-store", "{path}");
            assert_eq!(headers["referrer-policy"], "no-referrer", "{path}");
        }
    }

    #[tokio::test]
    async fn index_escapes_hostile_strings() {
        let (_, _, body) = get_path(&fixture(), "/").await;
        assert!(!body.contains("<script>alert(1)"));
        assert!(body.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    }

    #[tokio::test]
    async fn go_redirects_only_for_listed_instances() {
        let omp = fixture();
        let (status, headers, body) = get_path(&omp, "/go/inst-bbb/view").await;
        assert_eq!(status, StatusCode::FOUND);
        assert_eq!(headers[header::LOCATION], SECRET);
        assert!(!body.contains(SECRET));
        let (status, _, _) = get_path(&omp, "/go/inst-aaa/control").await;
        assert_eq!(status, StatusCode::FOUND);
        assert_eq!(
            *omp.links.lock(),
            vec![
                ("inst-bbb".to_string(), Access::View),
                ("inst-aaa".to_string(), Access::Control)
            ]
        );
    }

    #[tokio::test]
    async fn go_rejects_unknown_ids_and_kinds_without_calling_link() {
        let omp = fixture();
        for path in [
            "/go/unknown/view",
            "/go/%2D%2Dhelp/control",
            "/go/inst-aaa/admin",
        ] {
            let (status, _, _) = get_path(&omp, path).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        }
        assert!(omp.links.lock().is_empty());
    }

    async fn delete_path(omp: &Arc<FakeOmp>, path: &str) -> (StatusCode, String) {
        let req = Request::delete(path).body(Body::empty()).unwrap();
        call(router(omp.clone(), launcher(Vec::new(), &[])), req).await
    }

    #[tokio::test]
    async fn stop_kills_the_pid_of_a_listed_instance() {
        let omp = fixture();
        let (status, body) = delete_path(&omp, "/api/sessions/inst-aaa").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(body.contains("\"stopped\":true"));
        assert_eq!(*omp.stops.lock(), vec![4242]);
    }

    #[tokio::test]
    async fn stop_rejects_unknown_instances_without_calling_stop() {
        let omp = fixture();
        let (status, _) = delete_path(&omp, "/api/sessions/unknown").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(omp.stops.lock().is_empty());
    }

    #[tokio::test]
    async fn stop_502s_when_the_host_has_no_pid() {
        let mut hosts = parse_hosts(FIXTURE).unwrap();
        hosts[0].pid = None;
        let omp = FakeOmp::new(Ok(hosts));
        let (status, body) = delete_path(&omp, "/api/sessions/inst-aaa").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("pid"));
        assert!(omp.stops.lock().is_empty());
    }

    #[tokio::test]
    async fn stop_failure_is_502_with_the_error() {
        let omp = Arc::new(FakeOmp {
            hosts: Ok(parse_hosts(FIXTURE).unwrap()),
            links: Mutex::new(Vec::new()),
            starts: Mutex::new(Vec::new()),
            start_error: None,
            stops: Mutex::new(Vec::new()),
            stop_error: Some("access denied".into()),
            resumes: Mutex::new(Vec::new()),
            resume_error: None,
            calls: Mutex::new(Vec::new()),
        });
        let (status, body) = delete_path(&omp, "/api/sessions/inst-aaa").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("access denied"));
    }

    async fn resume_path(omp: &Arc<FakeOmp>, path: &str) -> (StatusCode, String) {
        let req = Request::post(path).body(Body::empty()).unwrap();
        call(router(omp.clone(), launcher(Vec::new(), &[])), req).await
    }

    #[tokio::test]
    async fn resume_stops_then_restarts_the_listed_instance() {
        let omp = fixture();
        let (status, body) = resume_path(&omp, "/api/sessions/inst-aaa/resume").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(body.contains("\"resumed\":true"));
        assert_eq!(*omp.stops.lock(), vec![4242]);
        assert_eq!(
            *omp.resumes.lock(),
            vec![(
                std::path::PathBuf::from(
                    "C:\\Users\\yukimemi\\src\\github.com\\yukimemi\\omp-deck"
                ),
                "sess-1".to_string()
            )]
        );
        assert_eq!(*omp.calls.lock(), vec!["stop", "resume"]);
    }

    #[tokio::test]
    async fn resume_rejects_unknown_instances_without_calling_stop_or_resume() {
        let omp = fixture();
        let (status, _) = resume_path(&omp, "/api/sessions/unknown/resume").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(omp.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn resume_502s_without_calling_stop_when_the_host_is_missing_pid_cwd_or_session_id() {
        for (mutate, hint) in [
            ((|h: &mut Host| h.pid = None) as fn(&mut Host), "pid"),
            (
                (|h: &mut Host| h.cwd = String::new()) as fn(&mut Host),
                "cwd",
            ),
            (
                (|h: &mut Host| h.session_id = String::new()) as fn(&mut Host),
                "session id",
            ),
            (
                (|h: &mut Host| h.session_id = "-x".to_string()) as fn(&mut Host),
                "session id",
            ),
            (
                (|h: &mut Host| h.session_id = "sess;rm -rf".to_string()) as fn(&mut Host),
                "session id",
            ),
        ] {
            let mut hosts = parse_hosts(FIXTURE).unwrap();
            mutate(&mut hosts[0]);
            let omp = FakeOmp::new(Ok(hosts));
            let (status, body) = resume_path(&omp, "/api/sessions/inst-aaa/resume").await;
            assert_eq!(status, StatusCode::BAD_GATEWAY, "{hint}");
            assert!(body.contains(hint), "{hint}: {body}");
            assert!(omp.calls.lock().is_empty(), "{hint}");
        }
    }

    #[tokio::test]
    async fn resume_does_not_start_a_new_process_when_stop_fails() {
        let omp = Arc::new(FakeOmp {
            hosts: Ok(parse_hosts(FIXTURE).unwrap()),
            links: Mutex::new(Vec::new()),
            starts: Mutex::new(Vec::new()),
            start_error: None,
            stops: Mutex::new(Vec::new()),
            stop_error: Some("access denied".into()),
            resumes: Mutex::new(Vec::new()),
            resume_error: None,
            calls: Mutex::new(Vec::new()),
        });
        let (status, body) = resume_path(&omp, "/api/sessions/inst-aaa/resume").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("access denied"));
        assert!(omp.resumes.lock().is_empty());
        assert_eq!(*omp.calls.lock(), vec!["stop"]);
    }

    #[tokio::test]
    async fn resume_502s_mentioning_stopped_when_restart_fails() {
        let omp = Arc::new(FakeOmp {
            hosts: Ok(parse_hosts(FIXTURE).unwrap()),
            links: Mutex::new(Vec::new()),
            starts: Mutex::new(Vec::new()),
            start_error: None,
            stops: Mutex::new(Vec::new()),
            stop_error: None,
            resumes: Mutex::new(Vec::new()),
            resume_error: Some("no console".into()),
            calls: Mutex::new(Vec::new()),
        });
        let (status, body) = resume_path(&omp, "/api/sessions/inst-aaa/resume").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("stopped"));
        assert!(body.contains("no console"));
        assert_eq!(*omp.calls.lock(), vec!["stop", "resume"]);
    }

    #[tokio::test]
    async fn resume_rejects_get() {
        let omp = fixture();
        let req = Request::get("/api/sessions/inst-aaa/resume")
            .body(Body::empty())
            .unwrap();
        let (status, _) = call(router(omp.clone(), launcher(Vec::new(), &[])), req).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
        assert!(omp.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn omp_failure_is_502_with_error_and_never_an_empty_list() {
        let omp = FakeOmp::new(Err("kaboom <x>".into()));
        let (status, _, body) = get_path(&omp, "/").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("kaboom &lt;x&gt;"));
        assert!(!body.contains("no live omp sessions"));
        let (status, _, body) = get_path(&omp, "/api/hosts").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("kaboom"));
        let (status, _, _) = get_path(&omp, "/go/inst-aaa/view").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }

    #[tokio::test]
    async fn empty_list_is_ok_with_hint() {
        let omp = FakeOmp::new(Ok(Vec::new()));
        let (status, _, body) = get_path(&omp, "/").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("no live omp sessions"));
        let (status, _, body) = get_path(&omp, "/api/hosts").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("\"hosts\":[]"));
    }

    /// A tempdir holding one ghq-layout checkout, plus the path the scan reports.
    fn one_checkout() -> (tempfile::TempDir, Arc<Launcher>, String) {
        let t = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(t.path().join("h/o/r/.git")).unwrap();
        let l = launcher(vec![t.path().to_path_buf()], &["opus", "gpt-5.2"]);
        let path = repos::scan(&[t.path().to_path_buf()])[0].path.clone();
        (t, l, path)
    }

    async fn call(app: Router, req: Request<Body>) -> (StatusCode, String) {
        let res = app.oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn post_session(
        omp: &Arc<FakeOmp>,
        l: &Arc<Launcher>,
        body: serde_json::Value,
    ) -> (StatusCode, String) {
        let req = Request::post("/api/sessions")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        call(router(omp.clone(), l.clone()), req).await
    }

    #[tokio::test]
    async fn direct_start_uses_the_same_checkout_and_model_constraints_as_collab() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let app = router(omp.clone(), l);
        for (body, expected) in [
            (json!({"path": "--help"}), StatusCode::NOT_FOUND),
            (
                json!({"path": path, "model": "unconfigured"}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"path": path, "remote": "o/r"}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"path": path, "model": "opus"}),
                StatusCode::BAD_GATEWAY,
            ),
        ] {
            let req = Request::post("/api/direct")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            assert_eq!(call(app.clone(), req).await.0, expected);
        }
        assert_eq!(*omp.calls.lock(), vec!["direct"]);
        assert!(omp.starts.lock().is_empty());
    }

    #[tokio::test]
    async fn direct_discovery_does_not_depend_on_collab() {
        let omp = FakeOmp::new(Err("collab unavailable".into()));
        let (status, headers, body) = get_path(&omp, "/api/direct").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap(),
            json!({"version":1,"sessions":[],"capabilities":{"pinnedDirectPage":true}})
        );
        assert!(omp.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn pinned_direct_link_stays_bound_across_navigation_and_switches() {
        let omp = fixture();
        let direct = Arc::new(DirectSessions::default());
        let id = "bridge/one";
        crate::direct::tests::route_fixture(&direct, id);
        let app = router_for(AppState {
            omp: omp.clone(),
            launcher: launcher(Vec::new(), &[]),
            updater: FakeUpdater::new(false, Ok(None)),
            restart_tx: watch::channel(false).0,
            update_in_progress: Arc::new(AtomicBool::new(false)),
            direct: direct.clone(),
        });
        let get = |uri: &str| call(app.clone(), Request::get(uri).body(Body::empty()).unwrap());
        let page = "/direct/bridge%2Fone";
        let pinned = format!("{page}?sessionId=%6Friginal");
        let (status, body) = get(&pinned).await;
        assert_eq!(status, StatusCode::OK);
        let generation = direct.pin(id, "original").unwrap();
        assert!(body.contains(&format!(
            r#"<meta name="direct-generation" content="{generation}">"#
        )));
        let guard = format!("sessionId=original&generation={generation}");
        let events = format!("/api/direct/bridge%2Fone/events?after=0&{guard}");
        assert_eq!(get(&events).await.0, StatusCode::OK);
        for invalid in ["", "%FF", "a%2Fb", "original&sessionId=original"] {
            let (status, body) = get(&format!("{page}?sessionId={invalid}")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(!body.contains("id=\"composer\""));
        }

        crate::direct::tests::route_switch(&direct, id, "next");
        let (status, body) = get(&pinned).await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert!(!body.contains("id=\"composer\""));
        assert_eq!(get(&events).await.0, StatusCode::PRECONDITION_FAILED);
        for (method, route, body) in [
            ("POST", "/command", r#"{"type":"get_messages_page"}"#),
            (
                "POST",
                "/command",
                r#"{"type":"prompt","message":"not for next"}"#,
            ),
            (
                "POST",
                "/command",
                r#"{"type":"extension_ui_response","id":"dialog","cancelled":true}"#,
            ),
            ("DELETE", "", ""),
            ("POST", "/collab", ""),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(format!("/api/direct/bridge%2Fone{route}?{guard}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap();
            assert_eq!(
                call(app.clone(), request).await.0,
                StatusCode::PRECONDITION_FAILED
            );
        }
        assert!(omp.calls.lock().is_empty());
        assert_eq!(
            get("/api/direct/bridge%2Fone/events?after=0&sessionId=original")
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            get("/api/direct/bridge%2Fone/events?after=0").await.0,
            StatusCode::OK
        );
        let (status, body) = get(page).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains(r#"<meta name="direct-generation" content="">"#));

        crate::direct::tests::route_switch(&direct, id, "original");
        assert_eq!(get(&pinned).await.0, StatusCode::OK);
        assert_eq!(get(&events).await.0, StatusCode::PRECONDITION_FAILED);
    }

    #[tokio::test]
    async fn direct_routes_cannot_act_on_unknown_sessions() {
        let app = router(fixture(), launcher(Vec::new(), &[]));
        for request in [
            Request::get("/direct/unknown").body(Body::empty()).unwrap(),
            Request::get("/api/direct/unknown/events?after=0")
                .body(Body::empty())
                .unwrap(),
            Request::post("/api/direct/unknown/command")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"type":"get_state"}"#))
                .unwrap(),
            Request::delete("/api/direct/unknown")
                .body(Body::empty())
                .unwrap(),
            Request::post("/api/direct/unknown/collab")
                .body(Body::empty())
                .unwrap(),
        ] {
            assert_eq!(call(app.clone(), request).await.0, StatusCode::NOT_FOUND);
        }
    }

    fn idle_hosts() -> Vec<Host> {
        let mut hosts = parse_hosts(FIXTURE).unwrap();
        for host in &mut hosts {
            host.busy = false;
            host.input_required = false;
        }
        hosts
    }

    #[tokio::test]
    async fn switching_a_busy_collab_session_to_direct_changes_nothing() {
        let omp = fixture();
        // inst-aaa waits for input, inst-bbb is mid-turn.
        for id in ["inst-aaa", "inst-bbb"] {
            let (status, body) = resume_path(&omp, &format!("/api/sessions/{id}/direct")).await;
            assert_eq!(status, StatusCode::CONFLICT, "{id}");
            assert!(body.contains("busy"), "{body}");
        }
        let (status, _) = resume_path(&omp, "/api/sessions/unknown/direct").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            omp.calls.lock().is_empty(),
            "nothing was stopped or started"
        );
    }

    #[tokio::test]
    async fn switching_an_idle_collab_session_stops_it_then_opens_it_in_direct() {
        let omp = FakeOmp::new(Ok(idle_hosts()));
        let (status, body) = resume_path(&omp, "/api/sessions/inst-aaa/direct").await;
        // The fake cannot launch an RPC child; what matters is the order and
        // that a launch failure after the stop says so.
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(
            body.contains("stopped, but could not start Direct"),
            "{body}"
        );
        assert_eq!(*omp.calls.lock(), vec!["stop", "direct"]);
        assert_eq!(*omp.stops.lock(), vec![4242]);
        assert!(omp.resumes.lock().is_empty());
    }

    #[tokio::test]
    async fn switching_a_session_that_cannot_be_resumed_never_stops_it() {
        let mut hosts = idle_hosts();
        hosts[0].session_id = String::new();
        let omp = FakeOmp::new(Ok(hosts));
        let (status, _) = resume_path(&omp, "/api/sessions/inst-aaa/direct").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(omp.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn start_runs_omp_in_a_scanned_checkout_with_a_candidate_model() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let (status, body) = post_session(&omp, &l, json!({ "path": path, "model": "opus" })).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(body.contains("\"started\":true"));
        assert_eq!(
            *omp.starts.lock(),
            vec![(std::path::PathBuf::from(&path), Some("opus".to_string()))]
        );
    }

    #[tokio::test]
    async fn start_without_or_with_empty_model_passes_no_model() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        for body in [
            json!({ "path": path }),
            json!({ "path": path, "model": "" }),
            json!({ "path": path, "model": null }),
        ] {
            assert_eq!(post_session(&omp, &l, body).await.0, StatusCode::ACCEPTED);
        }
        let starts = omp.starts.lock();
        assert_eq!(starts.len(), 3);
        assert!(starts.iter().all(|(_, m)| m.is_none()));
    }

    #[tokio::test]
    async fn start_rejects_paths_the_scan_did_not_list() {
        let (t, l, path) = one_checkout();
        let omp = fixture();
        let elsewhere = tempfile::tempdir().unwrap();
        for bad in [
            elsewhere.path().display().to_string(),
            t.path().display().to_string(),
            format!("{path}{}..", std::path::MAIN_SEPARATOR),
            format!("{path} "),
            "--help".to_string(),
            String::new(),
        ] {
            let (status, _) = post_session(&omp, &l, json!({ "path": bad })).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{bad:?}");
        }
        assert!(omp.starts.lock().is_empty());
    }

    fn remote_launcher(root: &std::path::Path, gh: Arc<remote::fake::FakeGitHub>) -> Arc<Launcher> {
        Arc::new(Launcher {
            repos: repos::Cache::new(vec![root.to_path_buf()], std::time::Duration::from_secs(30)),
            remote: remote_of(gh),
            models: Vec::new(),
            catalog: Default::default(),
            sessions_root: None,
            home: None,
        })
    }

    #[tokio::test]
    async fn repos_lists_remote_only_entries_once_and_marks_them() {
        let t = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(t.path().join("github.com/o/r/.git")).unwrap();
        let gh = remote::fake::FakeGitHub::new(Ok(vec!["O/R".into(), "o/new".into()]));
        let l = remote_launcher(t.path(), gh);
        let res = call(
            router(FakeOmp::new(Ok(Vec::new())), l),
            Request::get("/api/repos").body(Body::empty()).unwrap(),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&res.1).unwrap();
        assert_eq!(v["repos"][0]["name"], "o/new");
        assert_eq!(v["repos"][0]["remote"], true);
        assert_eq!(v["repos"][0]["path"], "");
        assert_eq!(v["repos"][1]["name"], "o/r");
        assert_eq!(v["repos"][1]["remote"], false);
        assert_eq!(v["repos"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn remote_start_clones_then_starts_in_the_ghq_path() {
        let t = tempfile::tempdir().unwrap();
        let gh = remote::fake::FakeGitHub::new(Ok(vec!["acme/tool".into()]));
        let l = remote_launcher(t.path(), gh.clone());
        let omp = FakeOmp::new(Ok(Vec::new()));
        let (status, body) = post_session(&omp, &l, json!({ "remote": "acme/tool" })).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let want = std::path::PathBuf::from(repos::display_path(
            &t.path()
                .join("github.com/acme/tool")
                .canonicalize()
                .unwrap(),
        ));
        assert_eq!(gh.clones.lock().unwrap().len(), 1);
        assert_eq!(*omp.starts.lock(), vec![(want, None)]);
    }

    #[tokio::test]
    async fn remote_start_of_an_unknown_repo_is_404_without_cloning() {
        let t = tempfile::tempdir().unwrap();
        let gh = remote::fake::FakeGitHub::new(Ok(vec!["acme/tool".into()]));
        let l = remote_launcher(t.path(), gh.clone());
        let omp = FakeOmp::new(Ok(Vec::new()));
        let (status, _) = post_session(&omp, &l, json!({ "remote": "acme/other" })).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = post_session(&omp, &l, json!({ "remote": "../x/y" })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(gh.clones.lock().unwrap().is_empty());
        assert!(omp.starts.lock().is_empty());
    }

    #[tokio::test]
    async fn remote_clone_failure_is_502_and_starts_nothing() {
        let t = tempfile::tempdir().unwrap();
        let gh = Arc::new(remote::fake::FakeGitHub {
            clone_error: Some("permission denied".into()),
            ..Arc::try_unwrap(remote::fake::FakeGitHub::new(Ok(vec!["acme/tool".into()])))
                .ok()
                .unwrap()
        });
        let l = remote_launcher(t.path(), gh);
        let omp = FakeOmp::new(Ok(Vec::new()));
        let (status, body) = post_session(&omp, &l, json!({ "remote": "acme/tool" })).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("permission denied"), "{body}");
        assert!(omp.starts.lock().is_empty());
    }

    #[tokio::test]
    async fn start_needs_exactly_one_of_path_and_remote() {
        let (_t, l, path) = one_checkout();
        let omp = FakeOmp::new(Ok(Vec::new()));
        for body in [json!({}), json!({ "path": path, "remote": "o/r" })] {
            let (status, _) = post_session(&omp, &l, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
        assert!(omp.starts.lock().is_empty());
    }

    #[tokio::test]
    async fn start_rejects_models_that_are_not_candidates() {
        let (t, l, path) = one_checkout();
        let omp = fixture();
        for bad in ["OPUS", "opus ", "--yolo", "opus;calc", "gpt"] {
            let (status, _) = post_session(&omp, &l, json!({ "path": path, "model": bad })).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad:?}");
        }
        // No candidates configured: any non-empty model is refused too.
        let bare = launcher(vec![t.path().to_path_buf()], &[]);
        let (status, _) = post_session(&omp, &bare, json!({ "path": path, "model": "opus" })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(omp.starts.lock().is_empty());
    }

    #[tokio::test]
    async fn start_failure_is_502_with_the_error() {
        let (_t, l, path) = one_checkout();
        let omp = Arc::new(FakeOmp {
            hosts: Ok(Vec::new()),
            links: Mutex::new(Vec::new()),
            starts: Mutex::new(Vec::new()),
            start_error: Some("no console".into()),
            stops: Mutex::new(Vec::new()),
            stop_error: None,
            resumes: Mutex::new(Vec::new()),
            resume_error: None,
            calls: Mutex::new(Vec::new()),
        });
        let (status, body) = post_session(&omp, &l, json!({ "path": path })).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("no console"));
    }

    #[tokio::test]
    async fn start_rejects_unknown_fields_and_malformed_bodies() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let (status, _) = post_session(&omp, &l, json!({ "path": path, "args": ["--x"] })).await;
        assert!(status.is_client_error());
        let (status, _) = post_session(&omp, &l, json!({ "model": "opus" })).await;
        assert!(status.is_client_error());
        assert!(omp.starts.lock().is_empty());
    }

    #[tokio::test]
    async fn catalog_launch_after_restart_does_not_require_reopening_the_picker() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let (status, _) = post_session(&omp, &l, json!({"path": path, "model": "test/old"})).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(omp.starts.lock()[0].1.as_deref(), Some("test/old"));
    }

    #[tokio::test]
    async fn catalog_refresh_replaces_launch_choices_and_failure_preserves_them() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let request = |omp: Arc<FakeOmp>, refresh: bool| {
            let req = if refresh {
                Request::post("/api/models")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("null"))
            } else {
                Request::get("/api/models").body(Body::empty())
            };
            call(router(omp, l.clone()), req.unwrap())
        };
        let offline = FakeOmp::new(Err("offline".into()));
        for (source, refresh, expected, failed) in [
            (omp.clone(), false, "test/old", false),
            (omp.clone(), true, "test/new", false),
            (offline.clone(), false, "test/new", false),
            (offline, true, "test/new", true),
        ] {
            let (status, body) = request(source, refresh).await;
            assert_eq!(status, StatusCode::OK);
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v["models"], json!(["opus", "gpt-5.2", expected]));
            assert_eq!(v["failed"], failed);
        }

        l.catalog.snapshot.write().await.checked =
            Some(std::time::Instant::now() - std::time::Duration::from_secs(301));
        let _refresh = l.catalog.discovery.lock().await;
        for (model, status) in [
            ("test/new", StatusCode::ACCEPTED),
            ("test/old", StatusCode::BAD_REQUEST),
            ("test/missing", StatusCode::BAD_REQUEST),
        ] {
            let start = post_session(&omp, &l, json!({"path": path, "model": model}));
            let result = tokio::time::timeout(std::time::Duration::from_secs(2), start)
                .await
                .expect("launch must not wait for model discovery");
            assert_eq!(result.0, status);
        }
        assert_eq!(omp.starts.lock()[0].1.as_deref(), Some("test/new"));
    }

    #[tokio::test]
    async fn repos_and_models_endpoints() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let get = |app: Router, p: &'static str| async move {
            let (_, body) = call(app, Request::get(p).body(Body::empty()).unwrap()).await;
            serde_json::from_str::<serde_json::Value>(&body).unwrap()
        };
        let v = get(router(omp.clone(), l.clone()), "/api/repos").await;
        assert_eq!(v["repos"][0]["name"], "o/r");
        assert_eq!(v["repos"][0]["path"], path.as_str());
        assert!(v["hint"].is_null());
        let v = get(router(omp.clone(), l.clone()), "/api/models").await;
        assert_eq!(v["models"], json!(["opus", "gpt-5.2", "test/old"]));
        assert_eq!(v["favorites"], 2);
        let bare = || router(omp.clone(), launcher(Vec::new(), &[]));
        let v = get(bare(), "/api/repos").await;
        assert_eq!(v["repos"], json!([]));
        assert!(v["hint"].as_str().unwrap().contains("roots"));
        assert_eq!(
            get(bare(), "/api/models").await["models"],
            json!(["test/old"])
        );
    }

    /// Percent-encodes a path the way `encodeURIComponent` does for the one
    /// character that matters here: the path separator, which must survive
    /// as a single route segment.
    fn encode_path(path: &str) -> String {
        path.replace('\\', "%5C").replace('/', "%2F")
    }

    fn write_session_fixture(
        dir: &std::path::Path,
        filename: &str,
        title: &str,
        id: &str,
        cwd: &std::path::Path,
        age_secs: u64,
    ) {
        std::fs::create_dir_all(dir).unwrap();
        let body = format!(
            "{{\"type\":\"title\",\"v\":1,\"title\":{title},\"source\":\"auto\",\"updatedAt\":\"2026-01-01T00:00:00.000Z\"}}\n{{\"type\":\"session\",\"version\":3,\"id\":{id},\"timestamp\":\"2026-01-01T00:00:00.000Z\",\"cwd\":{cwd},\"title\":\"x\",\"titleSource\":\"auto\"}}\n",
            title = serde_json::to_string(title).unwrap(),
            id = serde_json::to_string(id).unwrap(),
            cwd = serde_json::to_string(&cwd.display().to_string()).unwrap(),
        );
        let path = dir.join(filename);
        std::fs::write(&path, body).unwrap();
        let mtime = std::time::SystemTime::now() - std::time::Duration::from_secs(age_secs);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
    }

    /// A ghq-layout checkout under a tempdir "home", plus a sessions root
    /// holding two resumable sessions and one still-locked (live) one.
    fn sessions_layout() -> (tempfile::TempDir, Arc<Launcher>, String, std::fs::File) {
        let t = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(t.path().join("h/o/r/.git")).unwrap();
        let home = t.path().canonicalize().unwrap();
        let path = repos::scan(&[t.path().to_path_buf()])[0].path.clone();
        let sessions_root = t.path().join("sessions");
        let dir = sessions_root.join("-h-o-r");
        let repo_path = std::path::Path::new(&path);
        write_session_fixture(
            &dir,
            "2026-01-01T00-00-00-000Z_older.jsonl",
            "Older session",
            "older",
            repo_path,
            120,
        );
        write_session_fixture(
            &dir,
            "2026-01-02T00-00-00-000Z_newer.jsonl",
            "Newer session",
            "newer",
            repo_path,
            10,
        );
        write_session_fixture(
            &dir,
            "2026-01-03T00-00-00-000Z_locked.jsonl",
            "Locked session",
            "locked",
            repo_path,
            1,
        );
        // Held for as long as the caller keeps the returned handle, like a
        // running omp; a bare leftover file would count as stale.
        let lock_path = dir.join(".2026-01-03T00-00-00-000Z_locked.jsonl.lock.os");
        std::fs::write(&lock_path, "").unwrap();
        let held = std::fs::File::open(&lock_path).unwrap();
        held.try_lock().unwrap();
        // A leftover lock file nobody holds must not hide its session.
        write_session_fixture(
            &dir,
            "2026-01-04T00-00-00-000Z_stale.jsonl",
            "Stale lock session",
            "stale",
            repo_path,
            5,
        );
        std::fs::write(
            dir.join(".2026-01-04T00-00-00-000Z_stale.jsonl.lock.os"),
            "",
        )
        .unwrap();
        let l = launcher_with_sessions(vec![t.path().to_path_buf()], sessions_root, home);
        (t, l, path, held)
    }

    #[tokio::test]
    async fn repo_sessions_lists_resumable_sessions_excluding_locked_ones() {
        let (_t, l, path, _lock) = sessions_layout();
        let omp = fixture();
        let (status, _, body) = {
            let app = router(omp.clone(), l.clone());
            let req = Request::get(format!("/api/repos/{}/sessions", encode_path(&path)))
                .body(Body::empty())
                .unwrap();
            let res = app.oneshot(req).await.unwrap();
            let (parts, body) = res.into_parts();
            let bytes = to_bytes(body, usize::MAX).await.unwrap();
            (
                parts.status,
                parts.headers,
                String::from_utf8_lossy(&bytes).into_owned(),
            )
        };
        assert_eq!(status, StatusCode::OK);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let ids: Vec<&str> = v["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["sessionId"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["stale", "newer", "older"]);
        assert_eq!(v["sessions"][1]["title"], "Newer session");
    }

    #[tokio::test]
    async fn repo_sessions_preserve_raw_titles_and_add_browser_display_titles() {
        let (_t, l, path, _lock) = sessions_layout();
        let dir = l.sessions_root.as_ref().unwrap().join("-h-o-r");
        let cases = [
            ("\u{f0093} RSRCH: Research", "RSRCH: Research"),
            ("\u{f0199} ATTMPT: Attempt", "ATTMPT: Attempt"),
            ("\u{f0668} FLAKY: Flaky", "FLAKY: Flaky"),
            ("\u{f04c1} SPLIT: Split", "SPLIT: Split"),
            ("  plain 日本語 🧪  ", "  plain 日本語 🧪  "),
            ("\u{e6ae} <b>&\"' body \u{f407}", "<b>&\"' body \u{f407}"),
            ("\u{f0093} \u{f0199} ", "case-6"),
            ("", "case-7"),
        ];
        for (i, (raw, _)) in cases.iter().enumerate() {
            write_session_fixture(
                &dir,
                &format!("2026-01-05T00-00-00-000Z_case-{i}.jsonl"),
                raw,
                &format!("case-{i}"),
                std::path::Path::new(&path),
                1,
            );
        }
        let original_entries = sessions::list(
            l.sessions_root.as_ref().unwrap(),
            l.home.as_deref(),
            std::path::Path::new(&path),
        );
        let (status, body) = call(
            router(fixture(), l),
            Request::get(format!("/api/repos/{}/sessions", encode_path(&path)))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let entries = v["sessions"].as_array().unwrap();
        for original in &original_entries {
            let mut entry = entries
                .iter()
                .find(|e| e["sessionId"] == original.session_id)
                .unwrap()
                .clone();
            entry.as_object_mut().unwrap().remove("displayTitle");
            assert_eq!(entry, serde_json::to_value(original).unwrap());
        }
        for (i, (raw, display)) in cases.iter().enumerate() {
            let entry = entries
                .iter()
                .find(|e| e["sessionId"] == format!("case-{i}"))
                .unwrap();
            assert_eq!(entry["title"], *raw);
            assert_eq!(entry["displayTitle"], *display);
            assert!(entry["updatedAtMs"].is_i64());
        }
        assert_eq!(
            entries.iter().find(|e| e["sessionId"] == "newer").unwrap()["displayTitle"],
            "Newer session"
        );
    }

    #[tokio::test]
    async fn repo_sessions_rejects_unknown_checkout_paths() {
        let (_t, l, _path, _lock) = sessions_layout();
        let omp = fixture();
        let (status, _) = call(
            router(omp.clone(), l.clone()),
            Request::get("/api/repos/%2Fnowhere/sessions")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn repo_sessions_is_an_empty_list_without_a_configured_sessions_root() {
        let (_t, l, path) = one_checkout();
        let omp = fixture();
        let (status, body) = call(
            router(omp.clone(), l.clone()),
            Request::get(format!("/api/repos/{}/sessions", encode_path(&path)))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap()["sessions"],
            json!([])
        );
    }

    async fn post_resume_session(
        omp: &Arc<FakeOmp>,
        l: &Arc<Launcher>,
        path: &str,
        session_id: &str,
    ) -> (StatusCode, String) {
        let req = Request::post(format!("/api/repos/{}/sessions/resume", encode_path(path)))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "session_id": session_id }).to_string()))
            .unwrap();
        call(router(omp.clone(), l.clone()), req).await
    }

    #[tokio::test]
    async fn resume_session_starts_the_named_past_session_without_stopping_anything() {
        let (_t, l, path, _lock) = sessions_layout();
        let omp = fixture();
        let (status, body) = post_resume_session(&omp, &l, &path, "newer").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(body.contains("\"resumed\":true"));
        assert_eq!(
            *omp.resumes.lock(),
            vec![(std::path::PathBuf::from(&path), "newer".to_string())]
        );
        assert!(omp.stops.lock().is_empty());
    }

    #[tokio::test]
    async fn resume_session_accepts_a_session_with_only_a_stale_lock_file() {
        let (_t, l, path, _lock) = sessions_layout();
        let omp = fixture();
        let (status, _) = post_resume_session(&omp, &l, &path, "stale").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(omp.resumes.lock().len(), 1);
    }

    #[tokio::test]
    async fn resume_session_rejects_an_id_the_rescan_does_not_list() {
        let (_t, l, path, _lock) = sessions_layout();
        let omp = fixture();
        for bad in ["locked", "unknown-id", "../escape"] {
            let (status, _) = post_resume_session(&omp, &l, &path, bad).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{bad}");
        }
        assert!(omp.resumes.lock().is_empty());
    }

    #[tokio::test]
    async fn resume_session_rejects_unknown_checkout_paths_without_calling_resume() {
        let (_t, l, _path, _lock) = sessions_layout();
        let omp = fixture();
        let (status, _) = post_resume_session(&omp, &l, "/nowhere", "newer").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(omp.resumes.lock().is_empty());
    }

    /// `sessions_layout` plus one session in a directory no scanned checkout
    /// owns, which only the cross-repo list can reach.
    fn add_unscanned_session(t: &tempfile::TempDir) -> std::path::PathBuf {
        let plain = t.path().join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        write_session_fixture(
            &t.path().join("sessions").join("-plain"),
            "2026-01-05T00-00-00-000Z_plain.jsonl",
            "Plain dir",
            "plain",
            &plain,
            1000,
        );
        plain
    }

    #[tokio::test]
    async fn past_sessions_lists_every_directory_newest_first_without_live_ones() {
        let (t, l, path, _lock) = sessions_layout();
        let plain = add_unscanned_session(&t);
        let (status, body) = call(
            router(fixture(), l),
            Request::get("/api/past-sessions")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let ids: Vec<_> = v["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["sessionId"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["stale", "newer", "older", "plain"]);
        let plain_entry = &v["sessions"][3];
        assert_eq!(plain_entry["cwd"], plain.display().to_string());
        assert_eq!(plain_entry["displayTitle"], "Plain dir");
        assert_eq!(v["sessions"][1]["cwd"], path);
    }

    async fn post_resume_past(
        omp: &Arc<FakeOmp>,
        l: &Arc<Launcher>,
        session_id: &str,
    ) -> StatusCode {
        let req = Request::post("/api/past-sessions/resume")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "session_id": session_id }).to_string()))
            .unwrap();
        call(router(omp.clone(), l.clone()), req).await.0
    }

    #[tokio::test]
    async fn past_session_resume_runs_in_the_cwd_recorded_by_the_session() {
        let (t, l, _path, _lock) = sessions_layout();
        let plain = add_unscanned_session(&t);
        let omp = fixture();
        assert_eq!(
            post_resume_past(&omp, &l, "plain").await,
            StatusCode::ACCEPTED
        );
        assert_eq!(*omp.resumes.lock(), vec![(plain, "plain".to_string())]);
        assert!(omp.stops.lock().is_empty());
    }

    #[tokio::test]
    async fn past_session_resume_rejects_live_unknown_and_traversal_ids() {
        let (_t, l, _path, _lock) = sessions_layout();
        let omp = fixture();
        for bad in ["locked", "unknown-id", "../escape", ""] {
            assert_eq!(
                post_resume_past(&omp, &l, bad).await,
                StatusCode::NOT_FOUND,
                "{bad}"
            );
        }
        assert!(omp.resumes.lock().is_empty());
    }

    #[tokio::test]
    async fn direct_resume_uses_saved_session_and_rejects_live_or_unknown_ids() {
        let (_t, l, path, _lock) = sessions_layout();
        let omp = fixture();
        let app = router(omp.clone(), l);
        for (body, expected) in [
            (json!({"resume":"locked"}), StatusCode::NOT_FOUND),
            (json!({"resume":"../escape"}), StatusCode::NOT_FOUND),
            (json!({"resume":"unknown-id"}), StatusCode::NOT_FOUND),
            (
                json!({"resume":"newer","path":"not a checkout"}),
                StatusCode::NOT_FOUND,
            ),
            (
                json!({"resume":"locked","path":path}),
                StatusCode::NOT_FOUND,
            ),
            (
                json!({"resume":"newer","path":path}),
                StatusCode::BAD_GATEWAY,
            ),
            (json!({"resume":"newer"}), StatusCode::BAD_GATEWAY),
        ] {
            let req = Request::post("/api/direct")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            assert_eq!(call(app.clone(), req).await.0, expected, "{body}");
        }
        assert_eq!(*omp.calls.lock(), vec!["direct", "direct"]);
        assert!(omp.resumes.lock().is_empty());
    }

    #[tokio::test]
    async fn manual_check_requires_header_respects_disable_and_never_installs() {
        for disabled in [false, true] {
            for with_header in [false, true] {
                let updater = FakeUpdater::new(disabled, Ok(Some(release("v9.9.9"))));
                let (tx, rx) = watch::channel(false);
                let app =
                    router_with_updater(fixture(), launcher(Vec::new(), &[]), updater.clone(), tx);
                let mut request = Request::post("/api/update/check");
                if with_header {
                    request = request.header("x-omp-deck-action", "check-update");
                }
                let response = app
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let allowed = with_header && !disabled;
                assert_eq!(
                    response.status(),
                    if allowed {
                        StatusCode::OK
                    } else {
                        StatusCode::FORBIDDEN
                    }
                );
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                if allowed {
                    assert!(
                        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["available"]
                            .as_bool()
                            .unwrap()
                    );
                }
                assert_eq!(*updater.newer_calls.lock(), u32::from(allowed));
                assert_eq!(*updater.installs.lock(), 0);
                assert!(!*rx.borrow());
            }
        }
    }

    #[tokio::test]
    async fn manual_check_failure_is_visible_without_install_or_restart() {
        let updater = FakeUpdater::new(false, Err("offline".into()));
        let (tx, rx) = watch::channel(false);
        let app = router_with_updater(fixture(), launcher(Vec::new(), &[]), updater.clone(), tx);
        let response = app
            .oneshot(
                Request::post("/api/update/check")
                    .header("x-omp-deck-action", "check-update")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"],
            "offline"
        );
        assert_eq!(*updater.installs.lock(), 0);
        assert!(!*rx.borrow());
    }

    async fn post_self_update(app: Router) -> (StatusCode, String) {
        let res = app
            .oneshot(
                Request::post("/api/self-update")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let (parts, body) = res.into_parts();
        let bytes = to_bytes(body, usize::MAX).await.unwrap();
        (parts.status, String::from_utf8_lossy(&bytes).into_owned())
    }

    #[tokio::test]
    async fn self_update_refuses_when_disabled_without_checking_github() {
        let omp = fixture();
        let updater = FakeUpdater::new(true, Err("must not be called".to_string()));
        let (tx, _rx) = watch::channel(false);
        let app = router_with_updater(omp, launcher(Vec::new(), &[]), updater.clone(), tx);
        let (status, body) = post_self_update(app).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body.contains("OMP_DECK_NO_AUTOUPDATE"));
        assert_eq!(*updater.newer_calls.lock(), 0);
        assert_eq!(*updater.installs.lock(), 0);
    }

    #[tokio::test]
    async fn self_update_does_nothing_when_already_up_to_date() {
        let omp = fixture();
        let updater = FakeUpdater::new(false, Ok(None));
        let (tx, mut rx) = watch::channel(false);
        let app = router_with_updater(omp, launcher(Vec::new(), &[]), updater.clone(), tx);
        let (status, body) = post_self_update(app).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("\"updated\":false"));
        assert_eq!(*updater.newer_calls.lock(), 1);
        assert_eq!(*updater.installs.lock(), 0);
        assert!(!*rx.borrow_and_update());
    }

    #[tokio::test]
    async fn self_update_reports_the_error_when_the_check_fails() {
        let omp = fixture();
        let updater = FakeUpdater::new(false, Err("github is down".to_string()));
        let (tx, _rx) = watch::channel(false);
        let app = router_with_updater(omp, launcher(Vec::new(), &[]), updater.clone(), tx);
        let (status, body) = post_self_update(app).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.contains("github is down"));
        assert_eq!(*updater.installs.lock(), 0);
    }

    #[tokio::test]
    async fn self_update_installs_and_triggers_restart_when_a_newer_release_is_found() {
        let omp = fixture();
        let updater = FakeUpdater::new(false, Ok(Some(release("v9.9.9"))));
        let (tx, mut rx) = watch::channel(false);
        let app = router_with_updater(omp, launcher(Vec::new(), &[]), updater.clone(), tx);
        let (status, body) = post_self_update(app).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(body.contains("v9.9.9"));
        // The install runs in the background; wait for the restart signal
        // it sends on success rather than sleeping a fixed amount.
        rx.changed().await.unwrap();
        assert!(*rx.borrow());
        assert_eq!(*updater.installs.lock(), 1);
    }

    #[tokio::test]
    async fn failed_install_does_not_restart_and_allows_retry() {
        let mut updater = FakeUpdater::new(false, Ok(Some(release("v9.9.9"))));
        Arc::get_mut(&mut updater).unwrap().install_result = Err("install failed".into());
        let (tx, rx) = watch::channel(false);
        let app = router_with_updater(fixture(), launcher(Vec::new(), &[]), updater.clone(), tx);
        for _ in 0..2 {
            let (status, _) = post_self_update(app.clone()).await;
            assert_eq!(status, StatusCode::ACCEPTED);
            tokio::task::yield_now().await;
            assert!(!*rx.borrow());
        }
        assert_eq!(*updater.installs.lock(), 2);
    }

    #[tokio::test]
    async fn self_update_second_request_is_rejected_while_the_first_is_in_progress() {
        let omp = fixture();
        let updater = FakeUpdater::new(false, Ok(Some(release("v9.9.9"))));
        let (tx, _rx) = watch::channel(false);
        let app = router_with_updater(omp, launcher(Vec::new(), &[]), updater.clone(), tx);
        let (status1, _) = post_self_update(app.clone()).await;
        assert_eq!(status1, StatusCode::ACCEPTED);
        let (status2, _) = post_self_update(app).await;
        assert_eq!(status2, StatusCode::CONFLICT);
        assert_eq!(*updater.newer_calls.lock(), 1);
    }

    async fn get_update(app: Router) -> (StatusCode, String) {
        let res = app
            .oneshot(Request::get("/api/update").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let (parts, body) = res.into_parts();
        let bytes = to_bytes(body, usize::MAX).await.unwrap();
        (parts.status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn update_json(
        updater: &Arc<FakeUpdater>,
    ) -> (StatusCode, serde_json::Value, watch::Receiver<bool>) {
        let (tx, rx) = watch::channel(false);
        let app = router_with_updater(fixture(), launcher(Vec::new(), &[]), updater.clone(), tx);
        let (status, body) = get_update(app).await;
        (status, serde_json::from_str(&body).unwrap(), rx)
    }

    #[tokio::test]
    async fn update_reports_a_newer_release() {
        let updater = FakeUpdater::new(false, Ok(Some(release("v9.9.9"))));
        let (status, v, rx) = update_json(&updater).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            v,
            json!({ "available": true, "to": "v9.9.9", "disabled": false, "error": null })
        );
        // A GET never installs or restarts.
        assert_eq!(*updater.installs.lock(), 0);
        assert!(!*rx.borrow());
    }

    #[tokio::test]
    async fn update_reports_unavailable_when_up_to_date() {
        let updater = FakeUpdater::new(false, Ok(None));
        let (status, v, _rx) = update_json(&updater).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            v,
            json!({ "available": false, "to": null, "disabled": false, "error": null })
        );
        assert_eq!(*updater.known_calls.lock(), 1);
    }

    #[tokio::test]
    async fn update_reports_unavailable_when_disabled_without_checking() {
        let updater = FakeUpdater::new(true, Ok(Some(release("v9.9.9"))));
        let (status, v, _rx) = update_json(&updater).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            v,
            json!({ "available": false, "to": null, "disabled": true, "error": null })
        );
        assert_eq!(*updater.known_calls.lock(), 0);
        assert_eq!(*updater.newer_calls.lock(), 0);
    }

    #[tokio::test]
    async fn update_reports_unavailable_when_the_check_fails() {
        let updater = FakeUpdater::new(false, Err("github is down".to_string()));
        let (status, v, _rx) = update_json(&updater).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            v,
            json!({ "available": false, "to": null, "disabled": false, "error": "github is down" })
        );
        assert_eq!(*updater.installs.lock(), 0);
    }
}
