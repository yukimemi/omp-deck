//! Deck-owned RPC children. Their lifetime is independent of browser connections.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    future::poll_fn,
    io,
    pin::Pin,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    process::{Child, ChildStderr, ChildStdin, ChildStdout},
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};

const MAX_PHYSICAL_FRAME: usize = 1024 * 1024;
const MAX_LOGICAL_FRAME: usize = 64 * 1024 * 1024;
const MAX_REPLAY_BYTES: usize = MAX_LOGICAL_FRAME;
const MAX_REPLAY_FRAMES: usize = 4096;
const MAX_CHUNKS: usize = 4096;
const MAX_COMMAND_BYTES: usize = 20 * 1024 * 1024;
const MAX_COMMANDS: usize = 64;
const CLOSE_GRACE: Duration = Duration::from_secs(5);
const DRAIN_GRACE: Duration = Duration::from_secs(2);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const EXIT_RETENTION: Duration = Duration::from_secs(300);
const STDERR_LIMIT: usize = 2048;
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static ID_PREFIX: LazyLock<String> = LazyLock::new(|| {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{:x}-{timestamp:x}", std::process::id())
});

#[derive(Default)]
pub struct DirectSessions {
    sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
}

#[derive(Serialize)]
pub struct SessionInfo {
    pub id: String,
    pub path: String,
    /// The omp session's title, once the child has reported it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The omp session this child currently has open, once known.
    #[serde(rename = "sessionId", skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub alive: bool,
    pub ready: bool,
    pub busy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Which omp session, in which directory, a Direct child is handing over.
pub struct SwitchTarget {
    pub path: String,
    pub session_id: String,
}

#[derive(Serialize)]
pub struct Events {
    pub frames: Vec<Frame>,
    pub cursor: u64,
    pub reset: bool,
    pub alive: bool,
    pub ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Retain validated JSON bytes, not a potentially much larger parsed message
/// tree. A poll takes cheap references and serializes outside the state lock.
#[derive(Clone)]
pub struct Frame(Arc<FrameJson>);

struct FrameJson {
    raw: Box<RawValue>,
}

impl Serialize for Frame {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.raw.serialize(serializer)
    }
}

impl Frame {
    fn from_json(text: String) -> Result<Self, String> {
        RawValue::from_string(text)
            .map(|raw| Self(Arc::new(FrameJson { raw })))
            .map_err(|error| format!("Invalid RPC JSON: {error}"))
    }

    fn text(&self) -> &str {
        self.0.raw.get()
    }

    fn len(&self) -> usize {
        self.text().len()
    }
}

#[derive(Debug)]
pub enum DirectError {
    NotFound,
    ConversationChanged,
    PinUnsupported,
    Invalid(String),
    Unavailable(String),
    Busy(String),
}

impl fmt::Display for DirectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("Direct session not found"),
            Self::ConversationChanged => {
                formatter.write_str("The conversation changed. Sending is disabled.")
            }
            Self::PinUnsupported => formatter.write_str(
                "Pinned Direct requires atomic conversation checks in the omp RPC child.",
            ),
            Self::Invalid(message) | Self::Unavailable(message) | Self::Busy(message) => {
                formatter.write_str(message)
            }
        }
    }
}

impl std::error::Error for DirectError {}

#[derive(Clone, Copy)]
pub(crate) enum Target<'a> {
    Any,
    Session(&'a str),
    Pinned(&'a str, u64),
}

impl Target<'_> {
    fn changed(self) -> DirectError {
        match self {
            Self::Pinned(..) => DirectError::ConversationChanged,
            _ => DirectError::NotFound,
        }
    }
}

struct Session {
    path: String,
    state: Arc<Mutex<SessionState>>,
    commands: mpsc::Sender<QueuedCommand>,
    command_budget: Arc<Semaphore>,
    close: watch::Sender<bool>,
    finished: watch::Receiver<Option<Result<(), String>>>,
}

struct SessionState {
    replay: Replay,
    model: Option<String>,
    alive: bool,
    ready: bool,
    error: Option<String>,
    activity: Activity,
    generation: u64,
    identity_generation: u64,
    pin_needs_confirmation: bool,
    fence: Option<(String, oneshot::Sender<bool>)>,
    /// Set once the session is being handed to a collab process; refuses
    /// further commands so nothing starts between the idle check and close.
    switching: bool,
    pending_commands: Vec<PendingCommand>,
    dialog_writes: usize,
    bound_dialog_writes: usize,
}

impl SessionState {
    fn busy(&self) -> bool {
        self.activity.busy()
            || !self.replay.pending.is_empty()
            || !self.pending_commands.is_empty()
            || self.dialog_writes != 0
    }
}

struct PendingCommand {
    kind: String,
    id: Option<String>,
    acknowledged: bool,
    prompt_finished: bool,
    bound: bool,
    transition: bool,
    dispatched: Option<u64>,
}

impl SessionState {
    fn response(&mut self, response: &Response, agent_invoked: Option<bool>) {
        if let Some(index) = self.pending_commands.iter().position(|pending| {
            !pending.acknowledged && pending.kind == response.command && pending.id == response.id
        }) {
            let pending = &mut self.pending_commands[index];
            if has_prompt_result(&pending.kind)
                && response.success
                && agent_invoked != Some(false)
                && !pending.prompt_finished
            {
                pending.acknowledged = true;
            } else {
                self.pending_commands.remove(index);
            }
        }
    }

    fn prompt_result(&mut self, id: Option<&str>) {
        if let Some(index) = self.pending_commands.iter().position(|pending| {
            has_prompt_result(&pending.kind)
                && pending.id.as_deref() == id
                && !pending.prompt_finished
        }) {
            if self.pending_commands[index].acknowledged {
                self.pending_commands.remove(index);
            } else {
                self.pending_commands[index].prompt_finished = true;
            }
        }
    }
}

type DispatchResult = Result<(), DirectError>;

struct QueuedCommand {
    bytes: Vec<u8>,
    id: Option<String>,
    kind: String,
    fence_only: bool,
    bound: Option<(u64, bool)>,
    receipt: Option<oneshot::Sender<DispatchResult>>,
    _budget: OwnedSemaphorePermit,
}

impl QueuedCommand {
    fn is_dialog(&self) -> bool {
        self.kind == "extension_ui_response"
    }

    fn matches(&self, pending: &PendingCommand) -> bool {
        pending.kind == self.kind && pending.id == self.id
    }
}

impl DirectSessions {
    pub fn start(
        &self,
        child: Child,
        path: String,
        model: Option<String>,
    ) -> Result<String, String> {
        self.start_with_retention(child, path, model, EXIT_RETENTION)
    }

    fn start_with_retention(
        &self,
        mut child: Child,
        path: String,
        model: Option<String>,
        retention: Duration,
    ) -> Result<String, String> {
        let stdin = child.stdin.take().ok_or("RPC child stdin is not piped")?;
        let stdout = child.stdout.take().ok_or("RPC child stdout is not piped")?;
        let id = format!(
            "d-{}-{:x}",
            *ID_PREFIX,
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        );
        let (commands, command_rx) = mpsc::channel(MAX_COMMANDS);
        let (close, close_rx) = watch::channel(false);
        let (finished_tx, finished) = watch::channel(None);
        let state = Arc::new(Mutex::new(SessionState {
            replay: Replay::new(MAX_REPLAY_BYTES, MAX_REPLAY_FRAMES),
            model,
            alive: true,
            ready: false,
            error: None,
            activity: Activity::default(),
            generation: 1,
            identity_generation: 1,
            pin_needs_confirmation: false,
            fence: None,
            switching: false,
            pending_commands: vec![PendingCommand {
                kind: "get_state".into(),
                id: Some("deck-state".into()),
                acknowledged: false,
                prompt_finished: false,
                bound: false,
                transition: false,
                dispatched: Some(1),
            }],
            dialog_writes: 0,
            bound_dialog_writes: 0,
        }));
        let session = Arc::new(Session {
            path,
            state: Arc::clone(&state),
            commands,
            command_budget: Arc::new(Semaphore::new(MAX_COMMAND_BYTES)),
            close,
            finished,
        });
        self.sessions.lock().unwrap().insert(id.clone(), session);
        let sessions = Arc::downgrade(&self.sessions);
        let session_id = id.clone();
        tokio::spawn(async move {
            supervise(
                child,
                stdin,
                stdout,
                state,
                command_rx,
                close_rx,
                finished_tx,
            )
            .await;
            tokio::time::sleep(retention).await;
            if let Some(sessions) = sessions.upgrade() {
                sessions.lock().unwrap().remove(&session_id);
            }
        });
        Ok(id)
    }

    pub fn list(&self) -> Vec<SessionInfo> {
        let sessions = self.sessions.lock().unwrap();
        let mut result = Vec::with_capacity(sessions.len());
        for (id, session) in sessions.iter() {
            let state = session.state.lock().unwrap();
            result.push(SessionInfo {
                id: id.clone(),
                path: session.path.clone(),
                name: state.activity.session_name.clone(),
                session_id: state.activity.session_id.clone(),
                model: state.model.clone(),
                alive: state.alive,
                ready: state.ready,
                busy: state.busy(),
                error: state.error.clone(),
            });
        }
        result.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        result
    }

    fn get(&self, id: &str) -> Result<Arc<Session>, DirectError> {
        self.sessions
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or(DirectError::NotFound)
    }

    pub(crate) fn pin(&self, id: &str, expected: &str) -> Result<u64, DirectError> {
        let session = self.get(id)?;
        let state = session.state.lock().unwrap();
        if !valid_session_id(expected) {
            return Err(DirectError::Invalid("Invalid omp session ID".into()));
        }
        state.check_session(Target::Pinned(expected, state.generation))?;
        if !state.alive || !state.ready {
            return Err(DirectError::ConversationChanged);
        }
        Ok(state.generation)
    }

    pub(crate) fn exists(&self, id: &str) -> bool {
        self.sessions.lock().unwrap().contains_key(id)
    }

    pub fn events(&self, id: &str, after: u64) -> Option<Events> {
        self.events_for(id, after, Target::Any).ok()
    }

    pub(crate) fn events_for(
        &self,
        id: &str,
        after: u64,
        target: Target<'_>,
    ) -> Result<Events, DirectError> {
        let session = self.get(id)?;
        let state = session.state.lock().unwrap();
        state.check_session(target)?;
        let (frames, cursor, reset) = match target {
            Target::Pinned(_, generation) => state.replay.since_generation(after, Some(generation)),
            _ => state.replay.since(after),
        };
        Ok(Events {
            frames,
            cursor,
            reset,
            alive: state.alive,
            ready: state.ready,
            error: state.error.clone(),
        })
    }

    /// Check that a session may be handed over to a collab process, and stop
    /// it taking commands: the caller closes it next. Refuses while a turn,
    /// compaction, retry or unanswered dialog is in flight, and while the
    /// omp session id is unknown (resuming a guess would open the wrong
    /// conversation).
    pub fn prepare_switch(&self, id: &str) -> Result<SwitchTarget, DirectError> {
        self.prepare_switch_for(id, Target::Any)
    }

    pub(crate) fn prepare_switch_for(
        &self,
        id: &str,
        target: Target<'_>,
    ) -> Result<SwitchTarget, DirectError> {
        let session = self.get(id)?;
        let mut state = session.state.lock().unwrap();
        state.check_session(target)?;
        if !state.alive || !state.ready || state.switching || *session.close.borrow() {
            return Err(DirectError::Unavailable(
                "Direct session is not running".into(),
            ));
        }
        if state.busy() {
            return Err(DirectError::Busy(
                "Session is busy; wait until it is idle".into(),
            ));
        }
        let Some(session_id) = state.activity.session_id.clone() else {
            return Err(DirectError::Unavailable(
                "The omp session id is not known yet; try again in a moment".into(),
            ));
        };
        state.switching = true;
        Ok(SwitchTarget {
            path: session.path.clone(),
            session_id,
        })
    }

    pub async fn send(&self, id: &str, command: Value) -> Result<(), DirectError> {
        self.send_for(id, command, Target::Any).await
    }

    pub(crate) async fn send_for(
        &self,
        id: &str,
        command: Value,
        target: Target<'_>,
    ) -> Result<(), DirectError> {
        if let Some(receipt) = self.enqueue(id, command, target)? {
            receipt
                .await
                .map_err(|_| DirectError::Unavailable("RPC command was not confirmed".into()))??;
        }
        Ok(())
    }

    pub(crate) async fn confirm(&self, id: &str, target: Target<'_>) -> DispatchResult {
        if matches!(target, Target::Pinned(..)) {
            let receipt = self
                .enqueue_rpc(id, json!({"type":"get_state"}), target, true)?
                .expect("pinned requests have a dispatch receipt");
            return receipt.await.map_err(|_| {
                DirectError::Unavailable("RPC identity check was interrupted".into())
            })?;
        }
        Ok(())
    }

    fn enqueue(
        &self,
        id: &str,
        command: Value,
        target: Target<'_>,
    ) -> Result<Option<oneshot::Receiver<DispatchResult>>, DirectError> {
        self.enqueue_rpc(id, command, target, false)
    }

    fn enqueue_rpc(
        &self,
        id: &str,
        mut command: Value,
        target: Target<'_>,
        fence_only: bool,
    ) -> Result<Option<oneshot::Receiver<DispatchResult>>, DirectError> {
        let session = self.get(id)?;
        validate_command(&command)?;
        // These commands can acknowledge before their input has settled.
        if command["type"].as_str().is_some_and(has_prompt_result) && command.get("id").is_none() {
            command["id"] = json!(format!(
                "deck-prompt-{}-{}",
                *ID_PREFIX,
                NEXT_ID.fetch_add(1, Ordering::Relaxed)
            ));
        }
        let kind = command["type"].as_str().expect("validated command");
        let is_dialog = kind == "extension_ui_response";
        let command_id = command["id"].as_str();
        // Slash commands are extensible and can switch conversations inside omp.
        let transition = changes_context(kind)
            || (matches!(kind, "prompt" | "steer" | "follow_up" | "abort_and_prompt")
                && command["message"].as_str().is_some_and(|message| {
                    message
                        .trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}')
                        .starts_with('/')
                }));
        let bytes = encode_command(&command)?;
        let budget = Arc::clone(&session.command_budget)
            .try_acquire_many_owned(bytes.len() as u32)
            .map_err(|_| DirectError::Unavailable("RPC command queue is full".into()))?;
        let mut state = session.state.lock().unwrap();
        state.check_session(target)?;
        if matches!(target, Target::Pinned(..)) && transition {
            return Err(DirectError::Invalid(
                "Conversation-changing and raw slash commands are disabled in a pinned page".into(),
            ));
        }
        if transition
            && (state.pending_commands.iter().any(|pending| pending.bound)
                || state.bound_dialog_writes != 0)
        {
            return Err(DirectError::Busy(
                "Wait for the current RPC command before changing conversations".into(),
            ));
        }
        if !state.alive || *session.close.borrow() || state.switching {
            return Err(DirectError::Unavailable(
                state
                    .error
                    .clone()
                    .unwrap_or_else(|| "RPC child is no longer running".into()),
            ));
        }
        if !state.ready {
            return Err(DirectError::Unavailable("RPC child is not ready".into()));
        }
        if !is_dialog && state.pending_commands.len() >= MAX_COMMANDS {
            return Err(DirectError::Unavailable("RPC command queue is full".into()));
        }
        if !is_dialog
            && !fence_only
            && state
                .pending_commands
                .iter()
                .any(|pending| pending.kind == kind && pending.id.as_deref() == command_id)
        {
            return Err(DirectError::Invalid(
                "RPC command id is already pending".into(),
            ));
        }
        let bound = match target {
            Target::Any => None,
            Target::Session(_) => Some((state.identity_generation, false)),
            Target::Pinned(_, generation) => Some((generation, true)),
        };
        let (receipt, completion) = if bound.is_some() {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        session
            .commands
            .try_send(QueuedCommand {
                bytes,
                id: command_id.map(str::to_owned),
                kind: kind.to_owned(),
                fence_only,
                bound,
                receipt,
                _budget: budget,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => {
                    DirectError::Unavailable("RPC command queue is full".into())
                }
                mpsc::error::TrySendError::Closed(_) => {
                    DirectError::Unavailable("RPC child is no longer accepting commands".into())
                }
            })?;
        if is_dialog {
            state.dialog_writes += 1;
            state.bound_dialog_writes += usize::from(matches!(target, Target::Pinned(..)));
        } else if !fence_only {
            state.pending_commands.push(PendingCommand {
                kind: kind.to_owned(),
                id: command_id.map(str::to_owned),
                acknowledged: false,
                prompt_finished: false,
                bound: matches!(target, Target::Pinned(..)),
                transition,
                dispatched: None,
            });
        }
        Ok(completion)
    }

    pub async fn close(&self, id: &str) -> Result<(), DirectError> {
        self.close_for(id, Target::Any).await
    }

    pub(crate) async fn close_for(&self, id: &str, target: Target<'_>) -> Result<(), DirectError> {
        let session = {
            let mut sessions = self.sessions.lock().unwrap();
            let session = sessions.get(id).ok_or(DirectError::NotFound)?;
            let state = session.state.lock().unwrap();
            state.check_session(target)?;
            session.close.send_replace(true);
            drop(state);
            sessions.remove(id).expect("session was present")
        };
        let mut finished = session.finished.clone();
        let completed = finished
            .wait_for(Option::is_some)
            .await
            .map_err(|_| DirectError::Unavailable("RPC child supervisor stopped".into()))?;
        completed
            .as_ref()
            .expect("supervisor finished")
            .clone()
            .map_err(DirectError::Unavailable)
    }
}

fn validate_command(command: &Value) -> Result<(), DirectError> {
    let invalid = |message: &str| DirectError::Invalid(message.to_owned());
    let object = command
        .as_object()
        .ok_or_else(|| invalid("Expected an RPC command object"))?;
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("Missing RPC command type"))?;
    let fields: &[&str] = match kind {
        "prompt" => &["message", "images", "streamingBehavior"],
        "steer" | "follow_up" | "abort_and_prompt" => &["message", "images"],
        "remove_queued_message" => &["message", "queue"],
        "promote_queued_message" => &["message"],
        "abort"
        | "abort_and_restore_queue"
        | "abort_and_deliver_queue"
        | "resume"
        | "get_state"
        | "get_messages"
        | "get_available_commands"
        | "get_available_models"
        | "get_available_thinking_levels"
        | "clear_context" => &[],
        "get_messages_page" => &["cursor", "limit"],
        "get_model_picker" => &["query", "limit"],
        "set_model" => &["provider", "modelId", "thinkingLevel", "role"],
        "set_thinking_level" => &["level"],
        "set_steering_mode" | "set_follow_up_mode" | "set_interrupt_mode" => &["mode"],
        "compact" => &["customInstructions"],
        // Never accept filesystem paths (including new_session.parentSession).
        "new_session" => &["sessionId"],
        "switch_session" => &["sessionId", "provider", "modelId"],
        "extension_ui_response" => &[
            "value",
            "confirmed",
            "cancelled",
            "timedOut",
            "answers",
            "data",
        ],
        _ => return Err(invalid("RPC command is not allowed")),
    };
    if object
        .keys()
        .any(|key| key != "type" && key != "id" && !fields.contains(&key.as_str()))
    {
        return Err(invalid("Unexpected RPC command field"));
    }
    if object.get("id").is_some_and(|id| !id.is_string()) {
        return Err(invalid("RPC command id must be a string"));
    }
    if kind == "extension_ui_response" {
        if object
            .get("id")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            return Err(invalid("Extension UI response requires an id"));
        }
        let fields = [
            ("value", object.get("value").is_some_and(Value::is_string)),
            (
                "confirmed",
                object.get("confirmed").is_some_and(Value::is_boolean),
            ),
            (
                "cancelled",
                object.get("cancelled").and_then(Value::as_bool) == Some(true),
            ),
            (
                "answers",
                object.get("answers").is_some_and(Value::is_array),
            ),
            ("data", object.get("data").is_some_and(Value::is_object)),
        ];
        if fields.iter().filter(|(_, valid)| *valid).count() != 1
            || fields
                .iter()
                .any(|(name, valid)| object.contains_key(*name) && !*valid)
            || object.get("timedOut").is_some_and(|value| {
                !value.is_boolean()
                    || object.get("cancelled").and_then(Value::as_bool) != Some(true)
            })
        {
            return Err(invalid("Invalid extension UI response"));
        }
    }
    if (kind == "switch_session" || object.contains_key("sessionId"))
        && !object
            .get("sessionId")
            .and_then(Value::as_str)
            .is_some_and(valid_session_id)
    {
        return Err(invalid("Expected a session ID, not a path"));
    }
    if matches!(
        kind,
        "prompt"
            | "steer"
            | "follow_up"
            | "abort_and_prompt"
            | "remove_queued_message"
            | "promote_queued_message"
    ) && !object.get("message").is_some_and(Value::is_string)
    {
        return Err(invalid("RPC command requires a message string"));
    }
    Ok(())
}

fn valid_session_id(id: &str) -> bool {
    id.len() <= 128 && !matches!(id, "." | "..") && crate::omp::valid_session_id(id)
}

fn encode_command(command: &Value) -> Result<Vec<u8>, DirectError> {
    struct Bounded(Vec<u8>);
    impl io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > MAX_COMMAND_BYTES - 1 - self.0.len() {
                return Err(io::Error::other("RPC command exceeds 20 MiB"));
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut output = Bounded(Vec::new());
    serde_json::to_writer(&mut output, command)
        .map_err(|error| DirectError::Invalid(error.to_string()))?;
    output.0.push(b'\n');
    Ok(output.0)
}

#[derive(Clone)]
struct RecordedFrame {
    first_cursor: u64,
    cursor: u64,
    frame: Frame,
    dialog_id: Option<String>,
    update: Option<UpdateKey>,
    generation: Option<u64>,
}

struct Replay {
    frames: VecDeque<RecordedFrame>,
    bytes: usize,
    cursor: u64,
    max_bytes: usize,
    max_frames: usize,
    // Dialogs cannot be recovered through get_state/get_messages. Pin only
    // unresolved requests, under their own identical count and byte limits.
    pending: HashMap<String, RecordedFrame>,
    pending_bytes: usize,
}

impl Replay {
    fn new(max_bytes: usize, max_frames: usize) -> Self {
        Self {
            frames: VecDeque::new(),
            bytes: 0,
            cursor: 0,
            max_bytes,
            max_frames,
            pending: HashMap::new(),
            pending_bytes: 0,
        }
    }

    #[cfg(test)]
    fn push(
        &mut self,
        frame: Frame,
        dialog_id: Option<String>,
        update: Option<UpdateKey>,
    ) -> Result<(), String> {
        self.record(frame, dialog_id, update, None)
    }

    fn record(
        &mut self,
        frame: Frame,
        dialog_id: Option<String>,
        update: Option<UpdateKey>,
        generation: Option<u64>,
    ) -> Result<(), String> {
        if let Some(id) = &dialog_id {
            self.resolve_dialog(id);
            if self.pending.len() >= self.max_frames
                || frame.len() > self.max_bytes - self.pending_bytes
            {
                return Err("Too many pending RPC extension dialogs".into());
            }
        }
        self.cursor += 1;
        let mut recorded = RecordedFrame {
            first_cursor: self.cursor,
            cursor: self.cursor,
            frame,
            dialog_id,
            update,
            generation,
        };
        // Adjacent deltas for the same block carry newer full snapshots.
        // Their positions remain represented by the merged cursor range;
        // never absorb block transitions, tool events, responses or dialogs.
        if recorded.update.is_some()
            && self.frames.back().is_some_and(|previous| {
                previous.generation == generation && previous.update == recorded.update
            })
        {
            let previous = self.frames.pop_back().expect("adjacent update exists");
            self.bytes -= previous.frame.len();
            recorded.first_cursor = previous.first_cursor;
        }
        if let Some(id) = &recorded.dialog_id {
            self.pending_bytes += recorded.frame.len();
            self.pending.insert(id.clone(), recorded.clone());
        }
        self.bytes += recorded.frame.len();
        self.frames.push_back(recorded);
        while self.frames.len() > self.max_frames || self.bytes > self.max_bytes {
            let evicted = self
                .frames
                .pop_front()
                .expect("nonempty replay exceeds limit");
            self.bytes -= evicted.frame.len();
        }
        Ok(())
    }

    fn resolve_dialog(&mut self, id: &str) -> bool {
        if let Some(recorded) = self.pending.remove(id) {
            self.pending_bytes -= recorded.frame.len();
            true
        } else {
            false
        }
    }

    fn since(&self, after: u64) -> (Vec<Frame>, u64, bool) {
        self.since_generation(after, None)
    }

    fn since_generation(&self, after: u64, generation: Option<u64>) -> (Vec<Frame>, u64, bool) {
        let visible =
            |frame: &RecordedFrame| generation.is_none() || generation == frame.generation;
        let oldest = self
            .frames
            .front()
            .map_or(self.cursor + 1, |frame| frame.first_cursor);
        let reset = after < oldest - 1 || after > self.cursor;
        let mut frames = Vec::new();
        if reset {
            let mut pending: Vec<_> = self
                .pending
                .values()
                .filter(|frame| frame.cursor < oldest && visible(frame))
                .collect();
            pending.sort_unstable_by_key(|frame| frame.cursor);
            frames.extend(pending.into_iter().map(|frame| frame.frame.clone()));
        }
        frames.extend(
            self.frames
                .iter()
                .filter(|frame| (reset || frame.cursor > after) && visible(frame))
                .filter(|frame| {
                    frame.dialog_id.as_ref().is_none_or(|id| {
                        self.pending
                            .get(id)
                            .is_some_and(|pending| pending.cursor == frame.cursor)
                    })
                })
                .map(|frame| frame.frame.clone()),
        );
        (frames, self.cursor, reset)
    }
}

#[derive(Deserialize)]
struct FrameHeader {
    #[serde(rename = "type")]
    kind: String,
}

fn frame_kind(text: &str) -> Result<String, String> {
    if !text.trim_start().starts_with('{') {
        return Err("RPC frame must be a JSON object".into());
    }
    serde_json::from_str::<FrameHeader>(text)
        .map(|header| header.kind)
        .map_err(|error| format!("Invalid RPC frame: {error}"))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Chunk<'a> {
    chunk_id: String,
    index: usize,
    count: usize,
    byte_length: usize,
    data: &'a str,
}

struct Assembly {
    id: String,
    next: usize,
    count: usize,
    byte_length: usize,
    bytes: Vec<u8>,
}

struct Decoder {
    assembly: Option<Assembly>,
    max_logical: usize,
    allow_chunks: bool,
}

impl Decoder {
    fn new() -> Self {
        Self {
            assembly: None,
            max_logical: MAX_LOGICAL_FRAME,
            allow_chunks: false,
        }
    }

    fn decode(&mut self, text: String) -> Result<Option<(String, Frame)>, String> {
        let kind = frame_kind(&text)?;
        if kind != "rpc_chunk" {
            self.finish()?;
            if text.len() > self.max_logical {
                return Err("RPC frame exceeds reassembly limit".into());
            }
            return Frame::from_json(text).map(|frame| Some((kind, frame)));
        }
        if !self.allow_chunks {
            return Err("RPC chunks arrived before protocol negotiation".into());
        }
        let chunk: Chunk<'_> =
            serde_json::from_str(&text).map_err(|error| format!("Invalid RPC chunk: {error}"))?;
        if chunk.chunk_id.is_empty()
            || chunk.count == 0
            || chunk.count > MAX_CHUNKS
            || chunk.count > chunk.byte_length
            || chunk.index >= chunk.count
            || chunk.byte_length > self.max_logical
        {
            return Err("Invalid RPC chunk metadata".into());
        }
        if self.assembly.is_none() {
            if chunk.index != 0 {
                return Err("RPC chunk sequence did not start at zero".into());
            }
            self.assembly = Some(Assembly {
                id: chunk.chunk_id.clone(),
                next: 0,
                count: chunk.count,
                byte_length: chunk.byte_length,
                bytes: Vec::new(),
            });
        }
        let assembly = self.assembly.as_mut().expect("chunk assembly initialized");
        if assembly.id != chunk.chunk_id
            || assembly.count != chunk.count
            || assembly.byte_length != chunk.byte_length
            || assembly.next != chunk.index
        {
            return Err("Interrupted or inconsistent RPC chunk sequence".into());
        }
        let decoded = STANDARD
            .decode(chunk.data)
            .map_err(|error| format!("Invalid RPC chunk base64: {error}"))?;
        let remaining = assembly.byte_length - assembly.bytes.len();
        let following = assembly.count - chunk.index - 1;
        if decoded.is_empty() || decoded.len() > remaining || remaining - decoded.len() < following
        {
            return Err("RPC chunk byte length mismatch".into());
        }
        assembly.bytes.extend_from_slice(&decoded);
        assembly.next += 1;
        if assembly.next != assembly.count {
            return Ok(None);
        }
        let completed = self.assembly.take().expect("completed RPC chunk assembly");
        if completed.bytes.len() != completed.byte_length {
            return Err("RPC chunk byte length mismatch".into());
        }
        let text = String::from_utf8(completed.bytes).map_err(|_| "Invalid RPC chunk UTF-8")?;
        let kind = frame_kind(&text)?;
        if kind == "rpc_chunk" || kind == "ready" {
            return Err("Unexpected nested RPC transport frame".into());
        }
        Frame::from_json(text).map(|frame| Some((kind, frame)))
    }

    fn finish(&self) -> Result<(), String> {
        if self.assembly.is_some() {
            Err("Incomplete RPC chunk sequence".into())
        } else {
            Ok(())
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ready {
    #[serde(default)]
    supported_protocol_versions: Vec<u32>,
    max_frame_bytes: Option<usize>,
    max_reassembled_frame_bytes: Option<usize>,
}

#[derive(Clone, PartialEq, Eq)]
struct UpdateKey {
    message_id: String,
    event: String,
    block: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MessageUpdate {
    message_id: Option<String>,
    message: Option<FullMessage>,
    assistant_message_event: Option<UpdateEvent>,
}

#[derive(Deserialize)]
struct FullMessage {
    content: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateEvent {
    #[serde(rename = "type")]
    kind: String,
    content_index: Option<usize>,
}

impl MessageUpdate {
    fn merge_key(self) -> Option<UpdateKey> {
        self.message?.content?;
        let event = self.assistant_message_event?;
        if !matches!(
            event.kind.as_str(),
            "text_delta" | "thinking_delta" | "toolcall_delta"
        ) {
            return None;
        }
        Some(UpdateKey {
            message_id: self.message_id?,
            event: event.kind,
            block: event.content_index?,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Dialog {
    method: String,
    id: Option<String>,
    target_id: Option<String>,
}

#[derive(Deserialize)]
struct Notice {
    level: String,
    message: String,
}

#[derive(Deserialize)]
struct Response {
    command: String,
    success: bool,
    id: Option<String>,
}

#[derive(Deserialize)]
struct Model {
    provider: String,
    id: String,
}

#[derive(Deserialize)]
struct Data<T> {
    data: Option<T>,
}

#[derive(Deserialize)]
struct StateModel {
    model: Option<Model>,
}

/// What the browser page tracks as "running", rebuilt from the RPC frames so
/// the dashboard can refuse to restart a session in the middle of a turn, and
/// can name the omp session a Direct child currently has open.
#[derive(Default)]
struct Activity {
    session_id: Option<String>,
    session_name: Option<String>,
    streaming: bool,
    unsettled: bool,
    compacting: bool,
    retrying: bool,
}

/// Frames `Activity` reads. Responses are parsed only for the commands in
/// `tracks_response`, since a history page can be megabytes.
fn tracks_frame(kind: &str) -> bool {
    matches!(
        kind,
        "agent_start"
            | "agent_end"
            | "session_settled"
            | "prompt_result"
            | "session_info_update"
            | "auto_compaction_start"
            | "auto_compaction_end"
            | "manual_compaction_start"
            | "manual_compaction_end"
            | "auto_retry_start"
            | "auto_retry_end"
    )
}

fn tracks_response(command: &str) -> bool {
    matches!(
        command,
        "get_state" | "switch_session" | "new_session" | "clear_context"
    )
}

fn flag(value: &Value, name: &str) -> Option<bool> {
    value.get(name).and_then(Value::as_bool)
}

fn text(value: &Value, name: &str) -> Option<String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn has_prompt_result(kind: &str) -> bool {
    matches!(kind, "prompt" | "abort_and_prompt")
}

fn changes_context(kind: &str) -> bool {
    matches!(kind, "new_session" | "switch_session" | "clear_context")
}

impl SessionState {
    fn check_session(&self, target: Target<'_>) -> Result<(), DirectError> {
        let expected = match target {
            Target::Any => return Ok(()),
            Target::Session(id) => id,
            Target::Pinned(id, generation) => {
                if self.generation != generation {
                    return Err(target.changed());
                }
                id
            }
        };
        let pinned = matches!(target, Target::Pinned(..));
        if self.switching
            || (pinned && self.pin_needs_confirmation)
            || self
                .pending_commands
                .iter()
                .any(|pending| pending.transition && (pinned || changes_context(&pending.kind)))
        {
            return Err(DirectError::Busy("Direct conversation is changing".into()));
        }
        if self.activity.session_id.as_deref() != Some(expected) {
            return Err(target.changed());
        }
        Ok(())
    }

    fn changing(&self) -> bool {
        self.pending_commands
            .iter()
            .any(|pending| pending.transition)
    }

    fn replay_generation(&self) -> Option<u64> {
        (!self.pin_needs_confirmation
            && self.activity.session_id.is_some()
            && !self
                .pending_commands
                .iter()
                .any(|pending| pending.transition && pending.dispatched.is_some()))
        .then_some(self.generation)
    }

    fn apply_activity(&mut self, frame: &Value) {
        if self.activity.apply(frame) {
            self.generation += 1;
            self.identity_generation += 1;
        }
    }

    fn finish_dialog_write(&mut self, bound: bool) {
        self.dialog_writes -= 1;
        self.bound_dialog_writes -= usize::from(bound);
    }

    fn forget_conversation(&mut self) {
        self.activity.session_id = None;
        self.activity.session_name = None;
        self.generation += 1;
        self.identity_generation += 1;
    }

    fn discard(&mut self, command: &QueuedCommand) {
        if command.is_dialog() {
            self.finish_dialog_write(matches!(command.bound, Some((_, true))));
        } else if !command.fence_only {
            self.pending_commands
                .retain(|pending| !command.matches(pending));
        }
    }

    fn record_incoming(
        &mut self,
        frame: Frame,
        dialog_id: Option<String>,
        update: Option<UpdateKey>,
        response: Option<&Response>,
        tracked: Option<&Value>,
    ) -> Result<(), String> {
        let generation = self.replay_generation();
        let fence = response.is_some_and(|response| {
            response.command == "get_state"
                && self
                    .fence
                    .as_ref()
                    .is_some_and(|(id, _)| response.id.as_ref() == Some(id))
        });
        if fence {
            let (_, reply) = self.fence.take().expect("matched fence response");
            if let Some(tracked) = tracked {
                self.apply_activity(tracked);
            }
            let _ = reply.send(tracked.is_some_and(|frame| frame["data"].is_object()));
            return Ok(());
        }
        let result = tracked.filter(|frame| frame["type"] == "prompt_result");
        // Delayed replies belong to the conversation that dispatched the command.
        let owner = if let Some(response) = response {
            self.pending_commands
                .iter()
                .find(|pending| {
                    !pending.acknowledged
                        && pending.kind == response.command
                        && pending.id == response.id
                })
                .and_then(|pending| pending.dispatched)
        } else if let Some(result) = result {
            let id = result["id"].as_str();
            self.pending_commands
                .iter()
                .find(|pending| has_prompt_result(&pending.kind) && pending.id.as_deref() == id)
                .and_then(|pending| pending.dispatched)
        } else {
            generation
        };
        if let Some(tracked) = tracked
            && ((response.is_none() && result.is_none())
                || owner == Some(self.generation)
                || response.is_some_and(|response| changes_context(&response.command)))
        {
            self.apply_activity(tracked);
            if !self.changing() && tracked["command"] == "get_state" && tracked["data"].is_object()
            {
                self.pin_needs_confirmation = false;
            }
        }
        if let Some(result) = result {
            self.prompt_result(result["id"].as_str());
        }
        if let Some(response) = response {
            if changes_context(&response.command) && !response.success {
                // A switch can fail after omp has started changing its context.
                self.forget_conversation();
            }
            self.response(
                response,
                tracked.and_then(|value| flag(&value["data"], "agentInvoked")),
            );
        }
        let visible = generation
            .filter(|&generation| self.generation == generation && owner == Some(generation));
        self.replay.record(frame, dialog_id, update, visible)
    }

    fn check_write(&self, command: &QueuedCommand) -> Result<(), DirectError> {
        if let Some((generation, pinned)) = command.bound {
            let active_generation = if pinned {
                self.generation
            } else {
                self.identity_generation
            };
            if active_generation != generation {
                return Err(if pinned {
                    DirectError::ConversationChanged
                } else {
                    DirectError::NotFound
                });
            }
            if pinned
                && command.is_dialog()
                && command
                    .id
                    .as_ref()
                    .and_then(|id| self.replay.pending.get(id))
                    .is_none_or(|dialog| dialog.generation != Some(generation))
            {
                return Err(DirectError::Busy(
                    "Extension dialog is no longer pending".into(),
                ));
            }
        }
        Ok(())
    }
}

impl Activity {
    fn busy(&self) -> bool {
        self.streaming || self.unsettled || self.compacting || self.retrying
    }

    /// Same rules as `direct.html`, so the dashboard and the chat page agree
    /// on what "busy" means.
    fn apply(&mut self, frame: &Value) -> bool {
        let mut changed = false;
        match frame.get("type").and_then(Value::as_str) {
            Some("response") if flag(frame, "success") == Some(true) => {
                let data = frame.get("data").filter(|data| data.is_object());
                match frame.get("command").and_then(Value::as_str) {
                    Some("get_state") => {
                        let Some(data) = data else { return false };
                        let id = text(data, "sessionId").filter(|id| valid_session_id(id));
                        changed = self.session_id != id;
                        self.session_id = id;
                        self.session_name = text(data, "sessionName");
                        self.streaming = flag(data, "isStreaming") == Some(true);
                        self.compacting = flag(data, "isCompacting") == Some(true);
                        self.unsettled = flag(data, "isSettled") == Some(false)
                            || flag(data, "hasPendingAsyncWork") == Some(true);
                    }
                    // The id is unknown until the next `get_state` or
                    // `session_info_update`; a stale one would resume the
                    // wrong conversation.
                    Some("switch_session" | "new_session" | "clear_context")
                        if data.is_none_or(|data| flag(data, "cancelled") != Some(true)) =>
                    {
                        changed = true;
                        self.session_id = None;
                        self.session_name = None;
                    }
                    _ => {}
                }
            }
            Some("agent_start") => {
                self.streaming = true;
                self.unsettled = true;
            }
            Some("agent_end") => {
                let terminal = flag(frame, "isTerminal") != Some(false);
                if terminal || flag(frame, "yielded") == Some(true) {
                    self.streaming = false;
                }
                self.unsettled = !terminal || flag(frame, "awaitingAsyncWork") == Some(true);
            }
            Some("session_settled") => {
                self.streaming = false;
                self.unsettled = false;
            }
            Some("prompt_result") if flag(frame, "sessionSettled") == Some(true) => {
                self.streaming = false;
                self.unsettled = false;
            }
            Some("auto_compaction_start" | "manual_compaction_start") => self.compacting = true,
            Some("auto_compaction_end" | "manual_compaction_end") => self.compacting = false,
            Some("auto_retry_start") => self.retrying = true,
            Some("auto_retry_end") => self.retrying = false,
            Some("session_info_update") => {
                let info = frame.get("info").unwrap_or(frame);
                if info.get("sessionId").is_some() {
                    let id = text(info, "sessionId").filter(|id| valid_session_id(id));
                    changed = self.session_id != id;
                    self.session_id = id;
                }
                if let Some(name) = text(info, "sessionName").or_else(|| text(info, "name")) {
                    self.session_name = Some(name);
                }
            }
            _ => {}
        }
        changed
    }
}

async fn read_stdout(
    stdout: impl AsyncRead + Unpin,
    state: Arc<Mutex<SessionState>>,
    ready_tx: oneshot::Sender<bool>,
    probe: Arc<Notify>,
) -> Result<(), String> {
    let mut reader = BufReader::new(stdout);
    let mut decoder = Decoder::new();
    let mut max_physical = MAX_PHYSICAL_FRAME;
    let mut ready_tx = Some(ready_tx);
    let mut negotiating = false;
    loop {
        let mut bytes = Vec::new();
        let count = (&mut reader)
            .take((max_physical + 1) as u64)
            .read_until(b'\n', &mut bytes)
            .await
            .map_err(|error| format!("RPC stdout read failed: {error}"))?;
        if count == 0 {
            return decoder.finish();
        }
        if count > max_physical {
            return Err("RPC physical frame exceeds transport limit".into());
        }
        if bytes.pop() != Some(b'\n') {
            return Err("RPC stdout closed in the middle of a frame".into());
        }
        let text = String::from_utf8(bytes).map_err(|_| "Invalid RPC stdout UTF-8")?;
        let Some((kind, frame)) = decoder.decode(text)? else {
            continue;
        };
        let mut ready = false;
        let mut dialog_id = None;
        let mut cancelled = None;
        let mut startup_error = None;
        let mut model = None;
        let mut update = None;
        let mut track = tracks_frame(&kind);
        let mut received_response = None;
        match kind.as_str() {
            "message_update" => {
                update = decode_metadata::<MessageUpdate>(&frame)
                    .ok()
                    .and_then(MessageUpdate::merge_key);
            }
            "ready" => {
                if ready_tx.is_none() {
                    return Err("Duplicate RPC ready frame".into());
                }
                let info: Ready = decode_metadata(&frame)?;
                max_physical = info
                    .max_frame_bytes
                    .unwrap_or(MAX_PHYSICAL_FRAME)
                    .min(MAX_PHYSICAL_FRAME);
                decoder.max_logical = info
                    .max_reassembled_frame_bytes
                    .unwrap_or(MAX_LOGICAL_FRAME)
                    .min(MAX_LOGICAL_FRAME);
                if max_physical == 0 || decoder.max_logical == 0 {
                    return Err("Invalid RPC transport limits".into());
                }
                negotiating = info.supported_protocol_versions.contains(&2);
                ready = true;
            }
            "response" => {
                let response: Response = decode_metadata(&frame)?;
                if response.command == "negotiate_protocol" && negotiating {
                    decoder.allow_chunks = response.success;
                    negotiating = false;
                }
                track = response.success
                    && (tracks_response(&response.command) || has_prompt_result(&response.command));
                if response.success {
                    let updated = match response.command.as_str() {
                        "get_state" => decode_metadata::<Data<StateModel>>(&frame)?
                            .data
                            .and_then(|data| data.model),
                        "set_model" => decode_metadata::<Data<Model>>(&frame)?.data,
                        _ => None,
                    };
                    model = updated.map(|model| format!("{}/{}", model.provider, model.id));
                }
                received_response = Some(response);
            }
            "extension_ui_request" => {
                let dialog: Dialog = decode_metadata(&frame)?;
                match dialog.method.as_str() {
                    "select" | "confirm" | "input" | "editor" | "ask" | "form" => {
                        dialog_id = Some(
                            dialog
                                .id
                                .filter(|id| !id.is_empty())
                                .ok_or("Extension dialog is missing its id")?,
                        );
                    }
                    "cancel" => cancelled = dialog.target_id,
                    _ => {}
                }
            }
            "notice" if ready_tx.is_some() => {
                let notice: Notice = decode_metadata(&frame)?;
                if notice.level == "error" {
                    startup_error = Some(notice.message);
                }
            }
            _ => {}
        }
        let tracked = if track {
            serde_json::from_str::<Value>(frame.text()).ok()
        } else {
            None
        };
        {
            let mut state = state.lock().unwrap();
            if let Some(id) = cancelled {
                state.replay.resolve_dialog(&id);
            }
            let was_changing = state.changing();
            state.record_incoming(
                frame,
                dialog_id,
                update,
                received_response.as_ref(),
                tracked.as_ref(),
            )?;
            if was_changing
                && !state.changing()
                && (state.activity.session_id.is_none() || state.pin_needs_confirmation)
            {
                probe.notify_one();
            }
            if let Some(error) = startup_error {
                state.error = Some(error);
            }
            if let Some(model) = model {
                state.model = Some(model);
            }
            if ready {
                state.ready = true;
            }
        }
        if ready {
            // Write negotiation ahead of every browser command, but do not
            // wait for its response: extensions can block startup on a dialog.
            let _ = ready_tx
                .take()
                .expect("first ready frame")
                .send(negotiating);
        }
    }
}

fn decode_metadata<T: serde::de::DeserializeOwned>(frame: &Frame) -> Result<T, String> {
    serde_json::from_str(frame.text())
        .map_err(|error| format!("Invalid RPC frame metadata: {error}"))
}

async fn await_ready(
    ready: oneshot::Receiver<bool>,
    limit: Duration,
) -> Result<Option<bool>, String> {
    timeout(limit, ready)
        .await
        .map(|result| result.ok())
        .map_err(|_| "Timed out waiting for RPC ready".into())
}

async fn write_stdin(
    mut stdin: ChildStdin,
    mut commands: mpsc::Receiver<QueuedCommand>,
    state: Arc<Mutex<SessionState>>,
    ready: oneshot::Receiver<bool>,
    close: watch::Receiver<bool>,
    probe: Arc<Notify>,
) -> Result<(), String> {
    if let Some(negotiate) = await_ready(ready, STARTUP_TIMEOUT).await? {
        if negotiate {
            stdin
                .write_all(b"{\"type\":\"negotiate_protocol\",\"protocolVersion\":2}\n")
                .await
                .map_err(|error| format!("RPC negotiation write failed: {error}"))?;
        }
        // Learn which omp session this child has open, and whether it is
        // busy, without waiting for a browser to ask. The browser ignores a
        // response to an id it never sent.
        stdin
            .write_all(b"{\"type\":\"get_state\",\"id\":\"deck-state\"}\n")
            .await
            .map_err(|error| format!("RPC state write failed: {error}"))?;
        loop {
            tokio::select! {
                command = commands.recv() => {
                    let Some(mut command) = command else { break };
                    dispatch_command(&mut stdin, &state, &close, &mut command).await?;
                }
                _ = probe.notified() => {
                    let id = format!("deck-probe-{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
                    let bytes = encode_command(&json!({"type":"get_state","id":id})).map_err(|error| error.to_string())?;
                    {
                        let mut state = state.lock().unwrap();
                        if state.activity.session_id.is_some() && !state.pin_needs_confirmation {
                            continue;
                        }
                        let generation = state.generation;
                        state.pending_commands.push(PendingCommand {
                            kind: "get_state".into(), id: Some(id), acknowledged: false,
                            prompt_finished: false, bound: false, transition: false,
                            dispatched: Some(generation),
                        });
                    }
                    stdin.write_all(&bytes).await.map_err(|error| format!("RPC state write failed: {error}"))?;
                }
            }
        }
    }
    Ok(())
}

async fn dispatch_command(
    stdin: &mut (impl AsyncWrite + Unpin),
    state: &Mutex<SessionState>,
    close: &watch::Receiver<bool>,
    command: &mut QueuedCommand,
) -> Result<(), String> {
    if matches!(command.bound, Some((_, true))) {
        // A state reply describes only that read. It cannot authorize the
        // next command, and omp has no atomic expected-session RPC guard.
        let result = if command.fence_only {
            confirm_child(stdin, state, close, command).await?
        } else {
            Err(DirectError::PinUnsupported)
        };
        state.lock().unwrap().discard(command);
        if let Some(receipt) = command.receipt.take() {
            let _ = receipt.send(result);
        }
        return Ok(());
    }
    write_command(stdin, state, close, command).await?;
    Ok(())
}

async fn confirm_child(
    stdin: &mut (impl AsyncWrite + Unpin),
    state: &Mutex<SessionState>,
    close: &watch::Receiver<bool>,
    command: &QueuedCommand,
) -> Result<DispatchResult, String> {
    let id = format!(
        "deck-fence-{}-{}",
        *ID_PREFIX,
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    );
    let bytes =
        encode_command(&json!({"type":"get_state","id":id})).map_err(|error| error.to_string())?;
    let (reply, observed) = oneshot::channel();
    {
        let mut state = state.lock().unwrap();
        if *close.borrow() {
            return Ok(Err(DirectError::Unavailable("RPC child is closing".into())));
        }
        if let Err(error) = state.check_write(command) {
            return Ok(Err(error));
        }
        state.fence = Some((id, reply));
    }
    stdin
        .write_all(&bytes)
        .await
        .map_err(|error| format!("RPC identity check write failed: {error}"))?;
    let confirmed = matches!(
        timeout(Duration::from_secs(5), observed).await,
        Ok(Ok(true))
    );
    let mut state = state.lock().unwrap();
    state.fence = None;
    let result = state.check_write(command).and_then(|()| {
        if !confirmed {
            Err(DirectError::Busy(
                "Could not confirm the active omp conversation".into(),
            ))
        } else if *close.borrow() {
            Err(DirectError::Unavailable("RPC child is closing".into()))
        } else {
            Ok(())
        }
    });
    Ok(result)
}

async fn write_command(
    stdin: &mut (impl AsyncWrite + Unpin),
    state: &Mutex<SessionState>,
    close: &watch::Receiver<bool>,
    command: &mut QueuedCommand,
) -> Result<bool, String> {
    let mut written = 0;
    loop {
        // Hold the state lock for each nonblocking write, never across an
        // await. The terminating newline commits the command to omp.
        let result = poll_fn(|cx| {
            let mut state = state.lock().unwrap();
            let checked = if *close.borrow() {
                Err(DirectError::Unavailable("RPC child is closing".into()))
            } else {
                state.check_write(command)
            };
            if let Err(error) = checked {
                state.discard(command);
                return Poll::Ready(Ok(Err(error)));
            }
            match Pin::new(&mut *stdin).poll_write(cx, &command.bytes[written..]) {
                Poll::Ready(Ok(0)) => Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                Poll::Ready(Ok(count)) => {
                    written += count;
                    if written != command.bytes.len() {
                        return Poll::Ready(Ok(Ok(())));
                    }
                    if command.is_dialog() {
                        let id = command.id.as_deref().expect("validated dialog id");
                        // RPC answers have no reply. Retire the dialog in the
                        // same generation that accepted the answer.
                        if state.replay.resolve_dialog(id) {
                            let result = Frame::from_json(
                                json!({
                                    "type": "extension_ui_request",
                                    "method": "cancel",
                                    "targetId": id,
                                })
                                .to_string(),
                            )
                            .and_then(|cancel| {
                                let generation = state.replay_generation();
                                state.replay.record(cancel, None, None, generation)
                            });
                            if let Err(error) = result {
                                return Poll::Ready(Err(io::Error::other(error)));
                            }
                        }
                        state.finish_dialog_write(matches!(command.bound, Some((_, true))));
                    } else {
                        let generation = state.generation;
                        let transitioning = state
                            .pending_commands
                            .iter()
                            .any(|pending| pending.transition && pending.dispatched.is_some());
                        if let Some(pending) = state
                            .pending_commands
                            .iter_mut()
                            .find(|pending| command.matches(pending))
                        {
                            let opaque_switch =
                                pending.transition && !changes_context(&pending.kind);
                            // Zero denotes a dispatched command whose reply
                            // cannot be attributed to a confirmed conversation.
                            pending.dispatched = Some(if transitioning || opaque_switch {
                                0
                            } else {
                                generation
                            });
                            if opaque_switch {
                                state.generation += 1;
                                state.pin_needs_confirmation = true;
                            }
                        }
                    }
                    Poll::Ready(Ok(Ok(())))
                }
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
        .map_err(|error| format!("RPC stdin write failed: {error}"))?;
        if let Err(error) = result {
            if let Some(receipt) = command.receipt.take() {
                let _ = receipt.send(Err(error));
            }
            if written != 0 {
                // No subsequent command may complete this partial JSON line.
                return Err("Conversation changed during a partial RPC write".into());
            }
            return Ok(false);
        }
        if written == command.bytes.len() {
            if let Some(receipt) = command.receipt.take() {
                let _ = receipt.send(Ok(()));
            }
            return Ok(true);
        }
    }
}

async fn supervise(
    mut child: Child,
    stdin: ChildStdin,
    stdout: ChildStdout,
    state: Arc<Mutex<SessionState>>,
    commands: mpsc::Receiver<QueuedCommand>,
    mut close: watch::Receiver<bool>,
    finished: watch::Sender<Option<Result<(), String>>>,
) {
    let (ready_tx, ready_rx) = oneshot::channel();
    let stderr = child
        .stderr
        .take()
        .map(|stderr| tokio::spawn(read_stderr(stderr)));
    let probe = Arc::new(Notify::new());
    let mut reader = tokio::spawn(read_stdout(
        stdout,
        Arc::clone(&state),
        ready_tx,
        Arc::clone(&probe),
    ));
    let mut writer = tokio::spawn(write_stdin(
        stdin,
        commands,
        Arc::clone(&state),
        ready_rx,
        close.clone(),
        probe,
    ));
    enum End {
        Exited(io::Result<std::process::ExitStatus>),
        Reader(Result<Result<(), String>, tokio::task::JoinError>),
        Writer(Result<Result<(), String>, tokio::task::JoinError>),
        Close,
    }
    let end = tokio::select! {
        result = child.wait() => End::Exited(result),
        result = &mut reader => End::Reader(result),
        result = &mut writer => End::Writer(result),
        _ = close.changed() => End::Close,
    };
    let closing = matches!(end, End::Close);
    let reader_finished = matches!(end, End::Reader(_));
    let mut error = None;
    if !matches!(end, End::Writer(_)) {
        writer.abort();
        let _ = writer.await;
    }
    // Dropping stdin requests normal shutdown. The reader stays live until
    // exit so even a child flushing a large final frame cannot deadlock close.
    let status = match end {
        End::Exited(Ok(status)) => Ok(status),
        End::Exited(Err(wait_error)) => {
            error = Some(format!("RPC child wait failed: {wait_error}"));
            stop_child(&mut child, true).await
        }
        End::Reader(result) => {
            error = task_error(result);
            stop_child(&mut child, error.is_some()).await
        }
        End::Writer(result) => {
            error = task_error(result);
            stop_child(&mut child, error.is_some()).await
        }
        End::Close => stop_child(&mut child, false).await,
    };
    if !reader_finished {
        let read_error = drain_reader(reader).await;
        if error.is_none() {
            error = read_error;
        }
    }
    let diagnostics = if let Some(mut stderr) = stderr {
        match timeout(DRAIN_GRACE, &mut stderr).await {
            Ok(Ok(tail)) => tail,
            Ok(Err(_)) => String::new(),
            Err(_) => {
                stderr.abort();
                let _ = stderr.await;
                String::new()
            }
        }
    } else {
        String::new()
    };
    let completion = status
        .as_ref()
        .map(|_| ())
        .map_err(|error| format!("RPC child could not be reaped: {error}"));
    {
        let mut state = state.lock().unwrap();
        state.alive = false;
        state.pending_commands.clear();
        state.dialog_writes = 0;
        state.bound_dialog_writes = 0;
        state.replay.pending.clear();
        state.replay.pending_bytes = 0;
        if state.error.is_none() {
            state.error = error.or_else(|| match status {
                Err(error) => Some(format!("RPC child wait failed: {error}")),
                Ok(status) if !closing && !state.ready => {
                    Some(format!("omp exited before ready ({status})"))
                }
                Ok(status) if !closing && !status.success() => {
                    Some(format!("omp exited ({status})"))
                }
                _ => None,
            });
        }
        if !closing
            && !state.ready
            && !diagnostics.is_empty()
            && let Some(error) = &mut state.error
        {
            error.push('\n');
            error.push_str(&diagnostics);
        }
    }
    finished.send_replace(Some(completion));
}

async fn read_stderr(mut stderr: ChildStderr) -> String {
    let mut tail = Vec::new();
    let mut chunk = [0; 1024];
    while let Ok(n) = stderr.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        let overflow = (tail.len() + n).saturating_sub(STDERR_LIMIT);
        tail.drain(..overflow);
        tail.extend_from_slice(&chunk[..n]);
    }
    String::from_utf8_lossy(&tail)
        .chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
        .collect::<String>()
        .trim()
        .to_owned()
}

async fn stop_child(child: &mut Child, kill_now: bool) -> io::Result<std::process::ExitStatus> {
    if !kill_now && let Ok(Ok(status)) = timeout(CLOSE_GRACE, child.wait()).await {
        return Ok(status);
    }
    match child.start_kill() {
        Ok(()) => child.wait().await,
        Err(error) => child.try_wait()?.ok_or(error),
    }
}

fn task_error(result: Result<Result<(), String>, tokio::task::JoinError>) -> Option<String> {
    match result {
        Ok(result) => result.err(),
        Err(error) => Some(format!("RPC transport task stopped: {error}")),
    }
}

async fn drain_reader(mut reader: JoinHandle<Result<(), String>>) -> Option<String> {
    match timeout(DRAIN_GRACE, &mut reader).await {
        Ok(result) => task_error(result),
        Err(_) => {
            reader.abort();
            let _ = reader.await;
            Some("RPC stdout did not close after process exit".into())
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn frame(value: Value) -> Frame {
        Frame::from_json(value.to_string()).unwrap()
    }

    fn decoded(frames: &[Frame]) -> Vec<Value> {
        frames
            .iter()
            .map(|frame| serde_json::from_str(frame.text()).unwrap())
            .collect()
    }

    #[test]
    fn adjacent_full_snapshots_coalesce_without_replay_gap() {
        let mut replay = Replay::new(1024, 1);
        let make_update = |text: &str| {
            frame(json!({
                "type": "message_update",
                "messageId": "message",
                "message": {"content": [{"type": "text", "text": text}]},
                "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": text}
            }))
        };
        let first = make_update("a");
        let latest = make_update("ab");
        for frame in [first, latest.clone()] {
            let key = decode_metadata::<MessageUpdate>(&frame)
                .unwrap()
                .merge_key();
            assert!(key.is_some());
            replay.push(frame, None, key).unwrap();
        }
        let (frames, cursor, reset) = replay.since(0);
        assert_eq!(cursor, 2);
        assert!(!reset);
        assert_eq!(decoded(&frames), decoded(&[latest]));
        replay
            .push(frame(json!({"type":"message_end"})), None, None)
            .unwrap();
        assert!(replay.since(0).2);
        assert!(!replay.since(2).2);
    }

    #[test]
    fn replay_detects_eviction_and_future_cursor() {
        let mut replay = Replay::new(1024, 2);
        for sequence in 1..=3 {
            replay
                .push(
                    frame(json!({"type": "event", "sequence": sequence})),
                    None,
                    None,
                )
                .unwrap();
        }
        let (frames, cursor, reset) = replay.since(0);
        assert_eq!(cursor, 3);
        assert!(reset);
        assert_eq!(
            decoded(&frames),
            vec![
                json!({"type": "event", "sequence": 2}),
                json!({"type": "event", "sequence": 3})
            ]
        );
        let (frames, _, reset) = replay.since(2);
        assert!(!reset);
        assert_eq!(
            decoded(&frames),
            vec![json!({"type": "event", "sequence": 3})]
        );
        assert!(replay.since(9).2);
    }

    #[test]
    fn replay_byte_eviction_retains_pending_dialog_until_answered() {
        let dialog = json!({"type":"extension_ui_request","method":"confirm","id":"ask"});
        let event = json!({"type":"event","payload":"x".repeat(90)});
        let mut replay = Replay::new(event.to_string().len(), 10);
        replay
            .push(frame(dialog.clone()), Some("ask".into()), None)
            .unwrap();
        replay.push(frame(event.clone()), None, None).unwrap();
        let (frames, _, reset) = replay.since(0);
        assert!(reset);
        assert_eq!(decoded(&frames), vec![dialog, event.clone()]);
        assert!(replay.resolve_dialog("ask"));
        assert_eq!(decoded(&replay.since(0).0), vec![event]);
    }

    #[test]
    fn validation_rejects_transport_commands_and_session_paths() {
        for invalid in [
            json!({"type":"bash","command":"echo hi"}),
            json!({"type":"negotiate_protocol","protocolVersion":2}),
            json!({"type":"host_tool_result","id":"x"}),
            json!({"type":"switch_session","sessionId":"../outside"}),
            json!({"type":"switch_session","sessionPath":"some.jsonl"}),
            json!({"type":"switch_session","sessionId":"known","sessionPath":"some.jsonl"}),
            json!({"type":"new_session","parentSession":"some.jsonl"}),
            json!({"type":"extension_ui_response","confirmed":true}),
            json!(["prompt"]),
        ] {
            assert!(
                matches!(validate_command(&invalid), Err(DirectError::Invalid(_))),
                "{invalid}"
            );
        }
        for valid in [
            json!({"type":"switch_session","sessionId":"019abc-def"}),
            json!({"type":"prompt","message":"Hello\nworld","id":"1"}),
            json!({"type":"extension_ui_response","id":"ask","cancelled":true}),
            json!({"type":"get_messages_page","cursor":"opaque","limit":64}),
        ] {
            validate_command(&valid).unwrap();
            let bytes = encode_command(&valid).unwrap();
            assert_eq!(bytes.last(), Some(&b'\n'));
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), valid);
        }
    }

    #[test]
    fn serialized_command_limit_includes_newline_and_escaping() {
        let mut command = json!({"type":"prompt","message":""});
        let overhead = encode_command(&command).unwrap().len();
        command["message"] = Value::String("x".repeat(MAX_COMMAND_BYTES - overhead - 2) + "\n");
        assert_eq!(encode_command(&command).unwrap().len(), MAX_COMMAND_BYTES);
        if let Value::String(message) = &mut command["message"] {
            message.push('x');
        }
        assert!(matches!(
            encode_command(&command),
            Err(DirectError::Invalid(_))
        ));
    }

    fn chunk(id: &str, index: usize, count: usize, total: usize, data: &[u8]) -> String {
        json!({"type":"rpc_chunk","chunkId":id,"index":index,"count":count,"byteLength":total,"data":STANDARD.encode(data)}).to_string()
    }

    fn v2() -> Decoder {
        let mut decoder = Decoder::new();
        decoder.allow_chunks = true;
        decoder
    }

    #[test]
    fn chunks_reassemble_split_utf8_before_parsing() {
        let payload = br#"{"type":"message_end","text":""#;
        let mut first = payload.to_vec();
        first.push(0xe3);
        let second = [0x81, 0x82, b'"', b'}'];
        let total = first.len() + second.len();
        let mut decoder = v2();
        assert!(
            decoder
                .decode(chunk("x", 0, 2, total, &first))
                .unwrap()
                .is_none()
        );
        let (kind, frame) = decoder
            .decode(chunk("x", 1, 2, total, &second))
            .unwrap()
            .unwrap();
        assert_eq!(kind, "message_end");
        assert_eq!(
            decoded(&[frame]),
            vec![json!({"type":"message_end","text":"あ"})]
        );
        decoder.finish().unwrap();
    }

    #[test]
    fn chunks_reject_interruption_mismatch_and_invalid_payloads() {
        let start = chunk("x", 0, 2, 20, b"{");
        for next in [
            chunk("other", 1, 2, 20, b"}"),
            chunk("x", 0, 2, 20, b"}"),
            chunk("x", 1, 3, 20, b"}"),
            chunk("x", 1, 2, 21, b"}"),
            chunk("x", 1, 2, 20, b"}"),
            json!({"type":"agent_end"}).to_string(),
        ] {
            let mut decoder = v2();
            assert!(decoder.decode(start.clone()).unwrap().is_none());
            assert!(decoder.finish().is_err());
            assert!(decoder.decode(next).is_err());
        }
        for invalid in [
            chunk("x", 0, 1, MAX_LOGICAL_FRAME + 1, b"{}"),
            chunk("x", 0, MAX_CHUNKS + 1, MAX_CHUNKS + 1, b"{"),
            chunk("x", 0, 1, 2, b"\xff\xfe"),
            chunk("x", 0, 1, 2, b"[]"),
            json!({"type":"rpc_chunk","chunkId":"x","index":0,"count":1,"byteLength":4,"data":"$$$$"}).to_string(),
        ] {
            assert!(v2().decode(invalid).is_err());
        }
        assert!(Decoder::new().decode(start).is_err());
    }

    fn non_rpc_child(arg: &str, stderr: std::process::Stdio) -> (tempfile::TempDir, Child) {
        // libtest is only a fixture, and the supervisor may kill it while
        // it writes a coverage profile. Keep that profile out of the test
        // runner's merge set; coverage of the RPC supervisor itself is intact.
        let profiles = tempfile::tempdir().unwrap();
        let child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg(arg)
            .env(
                "LLVM_PROFILE_FILE",
                profiles.path().join("child-%p.profraw"),
            )
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        (profiles, child)
    }

    #[tokio::test]
    async fn invalid_child_output_stops_session_and_close_removes_it() {
        // Rust's own test executable has a non-RPC --help output on every
        // supported OS. Exercise failure/exit/close with a real piped child.
        let (_profiles, child) = non_rpc_child("--help", std::process::Stdio::null());
        let sessions = DirectSessions::default();
        let id = sessions.start(child, "path".into(), None).unwrap();
        let events = timeout(Duration::from_secs(5), async {
            loop {
                let events = sessions.events(&id, 0).unwrap();
                if !events.alive {
                    break events;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(events.error.is_some());
        assert!(matches!(
            sessions.send(&id, json!({"type":"get_state"})).await,
            Err(DirectError::Unavailable(_))
        ));
        sessions.close(&id).await.unwrap();
        assert!(sessions.events(&id, 0).is_none());
        assert!(sessions.list().is_empty());
    }

    #[tokio::test]
    async fn startup_failure_reports_bounded_child_stderr() {
        let (_profiles, child) = non_rpc_child(
            "--direct-smoke-unknown-option",
            std::process::Stdio::piped(),
        );
        let sessions = DirectSessions::default();
        let id = sessions.start(child, "path".into(), None).unwrap();
        let events = timeout(Duration::from_secs(5), async {
            loop {
                let events = sessions.events(&id, 0).unwrap();
                if !events.alive {
                    break events;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let error = events.error.unwrap();
        assert!(error.contains("direct-smoke-unknown-option"), "{error}");
        assert!(error.len() <= STDERR_LIMIT + 500);
        sessions.close(&id).await.unwrap();
    }

    #[tokio::test]
    async fn missing_ready_times_out() {
        let (sender, receiver) = oneshot::channel();
        assert_eq!(
            await_ready(receiver, Duration::from_millis(10)).await,
            Err("Timed out waiting for RPC ready".into())
        );
        drop(sender);
        let (sender, receiver) = oneshot::channel();
        sender.send(true).unwrap();
        assert_eq!(
            await_ready(receiver, Duration::from_secs(1)).await,
            Ok(Some(true))
        );
    }

    #[tokio::test]
    async fn exited_session_expires_without_dismiss() {
        let (_profiles, child) = non_rpc_child("--help", std::process::Stdio::null());
        let sessions = DirectSessions::default();
        let id = sessions
            .start_with_retention(child, "path".into(), None, Duration::from_millis(50))
            .unwrap();
        assert!(!sessions.events(&id, 0).unwrap().ready);
        timeout(Duration::from_secs(5), async {
            while sessions.events(&id, 0).is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(sessions.list().is_empty());
    }

    fn activity(frames: &[Value]) -> Activity {
        let mut activity = Activity::default();
        for frame in frames {
            activity.apply(frame);
        }
        activity
    }

    #[test]
    fn get_state_reports_the_session_and_what_is_running() {
        let mut activity = activity(&[json!({
            "type":"response","command":"get_state","success":true,
            "data":{"sessionId":"019abc","sessionName":"Fix it","isStreaming":false,
                "isCompacting":false,"isSettled":false}
        })]);
        assert_eq!(activity.session_id.as_deref(), Some("019abc"));
        assert_eq!(activity.session_name.as_deref(), Some("Fix it"));
        assert!(
            activity.busy(),
            "an unsettled session still has work running"
        );
        activity.apply(&json!({
            "type":"response","command":"get_state","success":true,
            "data":{"sessionId":"019abc","isSettled":true}
        }));
        assert!(!activity.busy());
    }

    #[test]
    fn a_turn_is_busy_until_the_session_settles() {
        let mut activity = Activity::default();
        activity.apply(&json!({"type":"agent_start"}));
        assert!(activity.busy());
        activity.apply(&json!({"type":"agent_end","isTerminal":false}));
        assert!(
            activity.busy(),
            "a non-terminal end is followed by more work"
        );
        activity.apply(&json!({"type":"agent_end","awaitingAsyncWork":true}));
        assert!(activity.busy(), "background work keeps the session busy");
        activity.apply(&json!({"type":"session_settled"}));
        assert!(!activity.busy());
    }

    #[test]
    fn compaction_and_retry_count_as_busy() {
        let mut activity = Activity::default();
        for (start, end) in [
            ("auto_compaction_start", "auto_compaction_end"),
            ("manual_compaction_start", "manual_compaction_end"),
            ("auto_retry_start", "auto_retry_end"),
        ] {
            activity.apply(&json!({ "type": start }));
            assert!(activity.busy(), "{start}");
            activity.apply(&json!({ "type": end }));
            assert!(!activity.busy(), "{end}");
        }
    }

    #[test]
    fn changing_session_forgets_the_old_id_unless_the_command_was_cancelled() {
        let mut activity = Activity {
            session_id: Some("old".into()),
            ..Activity::default()
        };
        activity.apply(&json!({
            "type":"response","command":"switch_session","success":true,"data":{"cancelled":true}
        }));
        assert_eq!(activity.session_id.as_deref(), Some("old"));
        activity.apply(&json!({
            "type":"response","command":"new_session","success":true,"data":{"cancelled":false}
        }));
        assert_eq!(activity.session_id, None);
        activity.apply(
            &json!({"type":"session_info_update","info":{"sessionId":"new","sessionName":"N"}}),
        );
        assert_eq!(activity.session_id.as_deref(), Some("new"));
        assert_eq!(activity.session_name.as_deref(), Some("N"));
    }

    #[test]
    fn session_ids_that_are_not_ids_are_not_kept() {
        let activity = activity(&[json!({
            "type":"response","command":"get_state","success":true,
            "data":{"sessionId":"../escape"}
        })]);
        assert_eq!(activity.session_id, None);
    }

    fn idle_session(
        sessions: &DirectSessions,
        id: &str,
        session_id: Option<&str>,
        busy: bool,
    ) -> mpsc::Receiver<QueuedCommand> {
        let (close, _) = watch::channel(false);
        let (_, finished) = watch::channel(None);
        let (commands, receiver) = mpsc::channel(1);
        let mut state = SessionState {
            replay: Replay::new(MAX_REPLAY_BYTES, MAX_REPLAY_FRAMES),
            model: None,
            alive: true,
            ready: true,
            error: None,
            activity: Activity::default(),
            generation: 1,
            identity_generation: 1,
            pin_needs_confirmation: false,
            fence: None,
            switching: false,
            pending_commands: Vec::new(),
            dialog_writes: 0,
            bound_dialog_writes: 0,
        };
        state.activity.session_id = session_id.map(str::to_owned);
        state.activity.streaming = busy;
        sessions.sessions.lock().unwrap().insert(
            id.into(),
            Arc::new(Session {
                path: "/work".into(),
                state: Arc::new(Mutex::new(state)),
                commands,
                command_budget: Arc::new(Semaphore::new(MAX_COMMAND_BYTES)),
                close,
                finished,
            }),
        );
        receiver
    }

    pub(crate) fn route_fixture(
        sessions: &DirectSessions,
        id: &str,
        active: watch::Receiver<&'static str>,
    ) -> JoinHandle<()> {
        let mut queue = idle_session(sessions, id, Some("original"), false);
        let session = sessions.get(id).unwrap();
        tokio::spawn(async move {
            let close = session.close.subscribe();
            while let Some(mut command) = queue.recv().await {
                let (mut stdin, child_stdin) = tokio::io::duplex(1024);
                let dispatch = dispatch_command(&mut stdin, &session.state, &close, &mut command);
                let child = async {
                    let line = BufReader::new(child_stdin)
                        .lines()
                        .next_line()
                        .await
                        .unwrap()
                        .unwrap();
                    let request: Value = serde_json::from_str(&line).unwrap();
                    assert_eq!(request["type"], "get_state");
                    let reply = json!({"type":"response","command":"get_state","id":request["id"],"success":true,"data":{"sessionId":*active.borrow()}});
                    let reply_frame = frame(reply.clone());
                    let response = decode_metadata(&reply_frame).unwrap();
                    session
                        .state
                        .lock()
                        .unwrap()
                        .record_incoming(reply_frame, None, None, Some(&response), Some(&reply))
                        .unwrap();
                };
                let (result, ()) = tokio::join!(dispatch, child);
                result.unwrap();
            }
        })
    }

    fn route_switch(sessions: &DirectSessions, id: &str, conversation: &str) {
        sessions
            .get(id)
            .unwrap()
            .state
            .lock()
            .unwrap()
            .apply_activity(
                &json!({"type":"session_info_update","info":{"sessionId":conversation}}),
            );
    }

    #[tokio::test]
    async fn bound_clients_cannot_read_or_send_to_a_new_conversation() {
        let sessions = DirectSessions::default();
        let mut receiver = idle_session(&sessions, "direct-1", Some("original"), false);
        let prompt = json!({"type":"prompt","id":"neovim","message":"hello"});
        assert!(
            sessions
                .events_for("direct-1", 0, Target::Session("original"))
                .is_ok()
        );

        sessions
            .send("direct-1", json!({"type":"new_session","id":"browser"}))
            .await
            .unwrap();
        receiver.try_recv().unwrap();
        assert!(matches!(
            sessions.pin("direct-1", "original"),
            Err(DirectError::Busy(_))
        ));
        assert!(matches!(
            sessions.enqueue("direct-1", prompt.clone(), Target::Session("original")),
            Err(DirectError::Busy(_))
        ));

        let session = sessions.sessions.lock().unwrap()["direct-1"].clone();
        {
            let mut state = session.state.lock().unwrap();
            state.pending_commands.clear();
            state.activity.session_id = Some("replacement".into());
        }
        assert!(matches!(
            sessions.events_for("direct-1", 0, Target::Session("original")),
            Err(DirectError::NotFound)
        ));
        assert!(matches!(
            sessions.enqueue("direct-1", prompt.clone(), Target::Session("original")),
            Err(DirectError::NotFound)
        ));
        assert!(receiver.try_recv().is_err());
        sessions
            .enqueue("direct-1", prompt, Target::Session("replacement"))
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&receiver.try_recv().unwrap().bytes).unwrap()["message"],
            "hello"
        );
    }

    #[tokio::test]
    async fn pinned_commands_cannot_cross_a_switch_at_dispatch() {
        let sessions = DirectSessions::default();
        let mut receiver = idle_session(&sessions, "deck", Some("original"), false);
        let generation = sessions.pin("deck", "original").unwrap();
        let target = Target::Pinned("original", generation);
        let session = sessions.get("deck").unwrap();
        let close = session.close.subscribe();

        for command in [
            json!({"type":"prompt","message":"image","images":[{"type":"image","mimeType":"image/png","data":"AAAA"}]}),
            json!({"type":"get_messages_page","cursor":"older"}),
            json!({"type":"extension_ui_response","id":"dialog","confirmed":true}),
        ] {
            let generation = sessions.pin("deck", "original").unwrap();
            let receipt = sessions
                .enqueue("deck", command, Target::Pinned("original", generation))
                .unwrap()
                .unwrap();
            assert!(matches!(
                sessions.enqueue("deck", json!({"type":"new_session"}), Target::Any),
                Err(DirectError::Busy(_))
            ));
            assert!(matches!(
                sessions.prepare_switch_for("deck", Target::Pinned("original", generation)),
                Err(DirectError::Busy(_))
            ));
            route_switch(&sessions, "deck", "replacement");
            route_switch(&sessions, "deck", "original");

            let mut written = Vec::new();
            assert!(
                !write_command(
                    &mut written,
                    &session.state,
                    &close,
                    &mut receiver.try_recv().unwrap()
                )
                .await
                .unwrap()
            );
            assert!(written.is_empty());
            assert!(matches!(
                receipt.await.unwrap(),
                Err(DirectError::ConversationChanged)
            ));
            assert!(!sessions.list()[0].busy);
        }
        assert!(matches!(
            sessions.events_for("deck", 0, target),
            Err(DirectError::ConversationChanged)
        ));

        let target = Target::Pinned("original", sessions.pin("deck", "original").unwrap());
        for command in [
            json!({"type":"switch_session","sessionId":"replacement"}),
            json!({"type":"prompt","message":"\u{feff} /new","images":[{"type":"image","data":"AAAA"}]}),
            json!({"type":"abort_and_prompt","message":"/extension-alias"}),
        ] {
            assert!(matches!(
                sessions.enqueue("deck", command, target),
                Err(DirectError::Invalid(_))
            ));
        }

        let receipt = sessions
            .enqueue("deck", json!({"type":"get_messages","id":"read"}), target)
            .unwrap()
            .unwrap();
        let mut written = Vec::new();
        assert!(
            write_command(
                &mut written,
                &session.state,
                &close,
                &mut receiver.try_recv().unwrap()
            )
            .await
            .unwrap()
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&written).unwrap()["type"],
            "get_messages"
        );
        assert!(receipt.await.unwrap().is_ok());
        assert!(matches!(
            sessions.enqueue("deck", json!({"type":"new_session"}), Target::Any),
            Err(DirectError::Busy(_))
        ));
    }

    #[tokio::test]
    async fn pinned_confirmation_observes_buffered_switch_but_never_authorizes_attachment() {
        for changed in [false, true] {
            let sessions = DirectSessions::default();
            let mut commands = idle_session(&sessions, "deck", Some("original"), false);
            let generation = sessions.pin("deck", "original").unwrap();
            let target = Target::Pinned("original", generation);
            let receipt = sessions
                .enqueue_rpc("deck", json!({"type":"get_state"}), target, true)
                .unwrap()
                .unwrap();
            let session = sessions.get("deck").unwrap();
            let (mut deck_stdin, child_stdin) = tokio::io::duplex(1024);
            let (mut child_stdout, deck_stdout) = tokio::io::duplex(1024);
            let close = session.close.subscribe();
            let mut command = commands.try_recv().unwrap();

            if changed {
                // The identity notification is already on stdout, but the
                // deck reader will not run until the writer sends its fence.
                child_stdout
                    .write_all(
                        b"{\"type\":\"session_info_update\",\"sessionId\":\"replacement\"}\n",
                    )
                    .await
                    .unwrap();
            }
            let dispatch = async {
                dispatch_command(&mut deck_stdin, &session.state, &close, &mut command)
                    .await
                    .unwrap();
                drop(deck_stdin);
            };
            let child = async {
                let mut lines = BufReader::new(child_stdin).lines();
                let first: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(first["type"], "get_state");
                assert!(first.get("images").is_none());

                let reader = tokio::spawn(read_stdout(
                    deck_stdout,
                    Arc::clone(&session.state),
                    oneshot::channel().0,
                    Arc::new(Notify::new()),
                ));
                let active = if changed { "replacement" } else { "original" };
                let mut response = json!({"type":"response","command":"get_state","id":first["id"],"success":true,"data":{"sessionId":active}}).to_string();
                response.push('\n');
                child_stdout.write_all(response.as_bytes()).await.unwrap();
                assert!(lines.next_line().await.unwrap().is_none());
                drop(child_stdout);
                reader.await.unwrap().unwrap();
            };
            timeout(Duration::from_secs(2), async {
                tokio::join!(dispatch, child);
            })
            .await
            .unwrap();
            let result = receipt.await.unwrap();
            if changed {
                assert!(matches!(result, Err(DirectError::ConversationChanged)));
                assert!(!sessions.list()[0].busy);
            } else {
                assert!(result.is_ok());
                let receipt = sessions.enqueue(
                    "deck",
                    json!({"type":"prompt","message":"attached","images":[{"type":"image","mimeType":"image/png","data":"AAAA"}]}),
                    target,
                ).unwrap().unwrap();
                let mut written = Vec::new();
                dispatch_command(
                    &mut written,
                    &session.state,
                    &close,
                    &mut commands.try_recv().unwrap(),
                )
                .await
                .unwrap();
                assert!(matches!(
                    receipt.await.unwrap(),
                    Err(DirectError::PinUnsupported)
                ));
                assert!(written.is_empty());
                assert!(!sessions.list()[0].busy);
            }
        }
    }

    #[tokio::test]
    async fn legacy_session_clients_keep_streaming_and_sending_during_slash_prompts() {
        for slash_target in [Target::Any, Target::Session("original")] {
            let sessions = DirectSessions::default();
            let mut commands = idle_session(&sessions, "deck", Some("original"), false);
            let generation = sessions.pin("deck", "original").unwrap();
            let pinned = Target::Pinned("original", generation);
            let legacy = Target::Session("original");
            let mut written = Vec::new();
            let session = sessions.get("deck").unwrap();
            let close = session.close.subscribe();
            let receipt = sessions
                .enqueue(
                    "deck",
                    json!({"type":"prompt","id":"skill","message":"/skill:example"}),
                    slash_target,
                )
                .unwrap();
            assert!(sessions.events_for("deck", 0, legacy).is_ok());
            assert!(matches!(
                sessions.events_for("deck", 0, pinned),
                Err(DirectError::Busy(_))
            ));
            dispatch_command(
                &mut written,
                &session.state,
                &close,
                &mut commands.try_recv().unwrap(),
            )
            .await
            .unwrap();
            if let Some(receipt) = receipt {
                receipt.await.unwrap().unwrap();
            }

            let notice = json!({"type":"notice","message":"skill output"});
            session
                .state
                .lock()
                .unwrap()
                .record_incoming(frame(notice.clone()), None, None, None, None)
                .unwrap();
            let events = sessions.events_for("deck", 0, legacy).unwrap();
            assert_eq!(decoded(&events.frames), [notice]);
            assert_eq!(sessions.list()[0].session_id.as_deref(), Some("original"));
            assert!(matches!(
                sessions.events_for("deck", 0, pinned),
                Err(DirectError::ConversationChanged)
            ));
            assert!(matches!(
                sessions.pin("deck", "original"),
                Err(DirectError::Busy(_))
            ));

            let receipt = sessions
                .enqueue("deck", json!({"type":"abort","id":"stop"}), legacy)
                .unwrap()
                .unwrap();
            written.clear();
            dispatch_command(
                &mut written,
                &session.state,
                &close,
                &mut commands.try_recv().unwrap(),
            )
            .await
            .unwrap();
            receipt.await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&written).unwrap()["type"],
                "abort"
            );
        }
    }

    #[tokio::test]
    async fn a_switch_during_a_partial_write_never_commits_the_command() {
        let sessions = DirectSessions::default();
        let mut receiver = idle_session(&sessions, "deck", Some("original"), false);
        let generation = sessions.pin("deck", "original").unwrap();
        let receipt = sessions
            .enqueue(
                "deck",
                json!({"type":"prompt","message":"must not arrive"}),
                Target::Pinned("original", generation),
            )
            .unwrap()
            .unwrap();
        let session = sessions.get("deck").unwrap();
        let close = session.close.subscribe();
        let mut command = receiver.try_recv().unwrap();
        let (mut stdin, mut child) = tokio::io::duplex(1);
        let committed = async {
            let result = write_command(&mut stdin, &session.state, &close, &mut command).await;
            drop(stdin);
            result
        };
        let switched = async {
            let mut first = [0];
            child.read_exact(&mut first).await.unwrap();
            assert_eq!(first, [b'{']);
            route_switch(&sessions, "deck", "replacement");
            let mut rest = Vec::new();
            child.read_to_end(&mut rest).await.unwrap();
            assert!(rest.is_empty());
        };
        let (result, ()) = tokio::join!(committed, switched);
        assert!(result.is_err());
        assert!(matches!(
            receipt.await.unwrap(),
            Err(DirectError::ConversationChanged)
        ));
        assert!(!sessions.list()[0].busy);
    }

    #[tokio::test]
    async fn pinned_replay_omits_old_and_unattributed_frames_and_dialogs() {
        let sessions = DirectSessions::default();
        let mut receiver = idle_session(&sessions, "deck", Some("original"), false);
        let first = sessions.pin("deck", "original").unwrap();
        let session = sessions.get("deck").unwrap();
        {
            let mut state = session.state.lock().unwrap();
            state.replay = Replay::new(1024, 3);
            for (id, generation) in [("old-dialog", Some(first)), ("unknown-dialog", None)] {
                state
                    .replay
                    .record(frame(json!({"id":id})), Some(id.into()), None, generation)
                    .unwrap();
            }
        }
        sessions
            .send("deck", json!({"type":"get_state","id":"late"}))
            .await
            .unwrap();
        write_command(
            &mut tokio::io::sink(),
            &session.state,
            &session.close.subscribe(),
            &mut receiver.try_recv().unwrap(),
        )
        .await
        .unwrap();

        route_switch(&sessions, "deck", "replacement");
        let second = sessions.pin("deck", "replacement").unwrap();
        {
            let mut state = session.state.lock().unwrap();
            let reply = json!({"type":"response","command":"get_state","id":"late","success":true,"data":{"sessionId":"original"}});
            let late = frame(reply.clone());
            let response: Response = decode_metadata(&late).unwrap();
            state
                .record_incoming(late, None, None, Some(&response), Some(&reply))
                .unwrap();
            for id in ["current-dialog", "current-message"] {
                state
                    .record_incoming(
                        frame(json!({"id":id})),
                        (id == "current-dialog").then(|| id.into()),
                        None,
                        None,
                        None,
                    )
                    .unwrap();
            }
        }
        let pinned = sessions
            .events_for("deck", 0, Target::Pinned("replacement", second))
            .unwrap();
        let legacy = sessions.events("deck", 0).unwrap();
        assert!(pinned.reset);
        assert_eq!(pinned.cursor, legacy.cursor);
        assert_eq!(
            decoded(&pinned.frames),
            [
                json!({"id":"current-dialog"}),
                json!({"id":"current-message"})
            ]
        );
        assert_eq!(legacy.frames.len(), 5);
        assert!(
            sessions
                .events_for("deck", pinned.cursor, Target::Pinned("replacement", second))
                .unwrap()
                .frames
                .is_empty()
        );
    }

    #[tokio::test]
    async fn accepted_commands_block_switch_until_rpc_completion() {
        for (kind, success, agent_invoked) in [
            ("prompt", true, Some(true)),
            ("prompt", true, Some(false)),
            ("prompt", false, None),
            ("compact", true, None),
        ] {
            let sessions = DirectSessions::default();
            let mut receiver = idle_session(&sessions, "idle", Some("s1"), false);
            let command = if kind == "prompt" {
                json!({"type":kind,"id":"request","message":"hello"})
            } else {
                json!({"type":kind,"id":"request"})
            };
            sessions.send("idle", command).await.unwrap();
            assert!(sessions.list()[0].busy);
            assert!(matches!(
                sessions.prepare_switch("idle"),
                Err(DirectError::Busy(_))
            ));
            drop(receiver.try_recv().unwrap());
            assert!(matches!(
                sessions.prepare_switch("idle"),
                Err(DirectError::Busy(_))
            ));
            let session = sessions.sessions.lock().unwrap()["idle"].clone();
            {
                let mut state = session.state.lock().unwrap();
                state.response(
                    &Response {
                        command: kind.into(),
                        success,
                        id: Some("other".into()),
                    },
                    agent_invoked,
                );
                assert!(state.busy());
                state.response(
                    &Response {
                        command: kind.into(),
                        success,
                        id: Some("request".into()),
                    },
                    agent_invoked,
                );
            }
            if agent_invoked == Some(true) {
                assert!(matches!(
                    sessions.prepare_switch("idle"),
                    Err(DirectError::Busy(_))
                ));
                session.state.lock().unwrap().prompt_result(Some("request"));
            }
            assert!(!sessions.list()[0].busy);
            assert!(sessions.prepare_switch("idle").is_ok());
        }
    }

    #[tokio::test]
    async fn prepare_switch_refuses_busy_and_unidentified_sessions() {
        let sessions = DirectSessions::default();
        let _busy = idle_session(&sessions, "busy", Some("s1"), true);
        let _unknown = idle_session(&sessions, "unknown", None, false);
        assert!(matches!(
            sessions.pin("unknown", "s1"),
            Err(DirectError::ConversationChanged)
        ));
        assert!(matches!(
            sessions.prepare_switch("busy"),
            Err(DirectError::Busy(_))
        ));
        assert!(matches!(
            sessions.prepare_switch("unknown"),
            Err(DirectError::Unavailable(_))
        ));
        assert!(matches!(
            sessions.prepare_switch("missing"),
            Err(DirectError::NotFound)
        ));
        let listed = sessions.list();
        assert!(listed.iter().find(|s| s.id == "busy").unwrap().busy);
        assert!(!listed.iter().find(|s| s.id == "unknown").unwrap().busy);
    }

    #[tokio::test]
    async fn a_session_being_switched_takes_no_more_commands() {
        let sessions = DirectSessions::default();
        let _receiver = idle_session(&sessions, "idle", Some("s1"), false);
        let target = sessions.prepare_switch("idle").unwrap();
        assert_eq!(target.path, "/work");
        assert_eq!(target.session_id, "s1");
        assert!(matches!(
            sessions
                .send("idle", json!({"type":"prompt","message":"late"}))
                .await,
            Err(DirectError::Unavailable(_))
        ));
        assert!(matches!(
            sessions.prepare_switch("idle"),
            Err(DirectError::Unavailable(_))
        ));
    }
}
