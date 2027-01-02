//! A collab relay for this machine's own `omp` sessions.
//!
//! It speaks the contract of the public relay (`wss://my.omp.sh`): frames are
//! `[4-byte big-endian peer id][sealed payload]`, the host opens a room and
//! guests join it. Peer 0 from the host means every guest; frames from a guest
//! are stamped with its id. Everything that is not a room is the public web
//! client, fetched from upstream, so the page always matches what `omp` links to.
//!
//! What it adds: `omp` sends a joining guest the whole transcript, which takes
//! a phone many seconds. A browser gets only the recent tail of it here. That
//! needs the room key, which the relay asks the local `omp` for. A room whose
//! key or frames it cannot read is relayed untouched, as the public relay does.

use crate::omp::{Access, Omp};
use aws_lc_rs::aead::{AES_256_GCM, Aad, NONCE_LEN, Nonce, RandomizedNonceKey};
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout};

const WEB_CLIENT: &str = "https://my.omp.sh";
const WEB_TIMEOUT: Duration = Duration::from_secs(15);

const PEER_LEN: usize = 4;
/// `omp` keeps a frame around 1 MB; a guest's prompt may carry images.
const MAX_MESSAGE: usize = 32 * 1024 * 1024;
/// A peer this far behind is dropped; it then rejoins with a fresh snapshot.
const MAX_QUEUED: usize = 256 * 1024 * 1024;

const PING_EVERY: Duration = Duration::from_secs(20);
/// A socket that sent nothing, not even a pong, for this long is gone.
const IDLE_LIMIT: Duration = Duration::from_secs(60);
const CLOSE_GRACE: Duration = Duration::from_secs(2);

/// The web client shows the last 100 rows; tool calls and results pair up.
const TAIL_ENTRIES: usize = 200;
const TAIL_BYTES: usize = 384 * 1024;
/// Sent even past [`TAIL_BYTES`], so one huge entry does not hide the rest.
const TAIL_MIN_ENTRIES: usize = 10;
/// Entries above this lose tool details, long tool output and images.
const CLIP_ENTRY: usize = 8 * 1024;
const CLIP_TEXT: usize = 3 * 1024;

const LEARN_EVERY: Duration = Duration::from_millis(1500);
const LEARN_ATTEMPTS: u32 = 20;

struct RoomKey(RandomizedNonceKey);

impl RoomKey {
    /// `sealed` is `[12-byte nonce][ciphertext and tag]`.
    fn open(&self, sealed: &[u8]) -> Option<Vec<u8>> {
        let (nonce, sealed) = sealed.split_at_checked(NONCE_LEN)?;
        let nonce = Nonce::try_assume_unique_for_key(nonce).ok()?;
        let mut text = sealed.to_vec();
        let len = self
            .0
            .open_in_place(nonce, Aad::empty(), &mut text)
            .ok()?
            .len();
        text.truncate(len);
        Some(text)
    }

    /// A whole frame for `peer`, in the layout the host sends.
    fn seal(&self, peer: u32, mut text: Vec<u8>) -> Option<Bytes> {
        let nonce = self
            .0
            .seal_in_place_append_tag(Aad::empty(), &mut text)
            .ok()?;
        let mut frame = Vec::with_capacity(PEER_LEN + NONCE_LEN + text.len());
        frame.extend_from_slice(&peer.to_be_bytes());
        frame.extend_from_slice(nonce.as_ref());
        frame.extend_from_slice(&text);
        Some(frame.into())
    }
}

/// Room id and key from a link's fragment, `[<relay>/r/]<room>.<key>`. A
/// control link carries a write token after the 32 key bytes.
fn parse_room_link(url: &str) -> Option<(String, Vec<u8>)> {
    let link = url.split_once('#')?.1.rsplit('/').next()?;
    let (room, key) = link.split_once(['.', '#'])?;
    let mut key = BASE64_URL_SAFE_NO_PAD.decode(key.trim()).ok()?;
    if key.len() < AES_256_GCM.key_len() {
        return None;
    }
    key.truncate(AES_256_GCM.key_len());
    Some((room.to_string(), key))
}

#[derive(Deserialize)]
struct FrameHead<'a> {
    #[serde(borrow)]
    t: Cow<'a, str>,
    #[serde(default, rename = "final")]
    last: bool,
}

#[derive(Deserialize)]
struct SnapshotChunk<'a> {
    #[serde(borrow)]
    entries: Vec<&'a RawValue>,
}

fn clip_text(text: &str) -> String {
    let head = text.floor_char_boundary(CLIP_TEXT / 2);
    let tail = text.ceil_char_boundary(text.len() - CLIP_TEXT / 2);
    format!(
        "{}\n… [shortened by omp-deck] …\n{}",
        &text[..head],
        &text[tail..]
    )
}

/// A transcript entry without the bulk a phone does not need up front.
fn clip_entry(json: &str) -> Cow<'_, str> {
    if json.len() <= CLIP_ENTRY {
        return Cow::Borrowed(json);
    }
    let Ok(mut entry) = serde_json::from_str::<Value>(json) else {
        return Cow::Borrowed(json);
    };
    let Some(message) = entry.get_mut("message").and_then(Value::as_object_mut) else {
        return Cow::Borrowed(json);
    };
    let tool_result = message.get("role").and_then(Value::as_str) == Some("toolResult");
    if tool_result {
        message.remove("details");
    }
    if let Some(blocks) = message.get_mut("content").and_then(Value::as_array_mut) {
        for block in blocks {
            let data = block.get("data").and_then(Value::as_str);
            if block["type"] == "image" && data.is_some_and(|d| d.len() > CLIP_ENTRY) {
                *block = json!({"type": "text", "text": "[image omitted by omp-deck]"});
            } else if tool_result
                && let Some(Value::String(text)) = block.get_mut("text")
                && text.len() > CLIP_TEXT
            {
                *text = clip_text(text);
            }
        }
    }
    Cow::Owned(entry.to_string())
}

/// One final `snapshot-chunk` holding the newest entries of `chunks`, or
/// `None` when a chunk is not what this relay knows how to read.
fn snapshot_tail(key: &RoomKey, chunks: &[Bytes]) -> Option<Vec<u8>> {
    let mut kept: Vec<String> = Vec::new();
    let mut bytes = 0;
    'chunks: for chunk in chunks.iter().rev() {
        let text = key.open(chunk.get(PEER_LEN..)?)?;
        let chunk: SnapshotChunk = serde_json::from_slice(&text).ok()?;
        for entry in chunk.entries.iter().rev() {
            let entry = clip_entry(entry.get());
            bytes += entry.len();
            let full = kept.len() >= TAIL_ENTRIES || bytes > TAIL_BYTES;
            if full && kept.len() >= TAIL_MIN_ENTRIES {
                break 'chunks;
            }
            kept.push(entry.into_owned());
        }
    }
    kept.reverse();
    let entries = kept.join(",");
    Some(format!(r#"{{"t":"snapshot-chunk","entries":[{entries}],"final":true}}"#).into_bytes())
}

/// What the tasks of one socket share with whoever sends to it.
struct Link {
    queued: AtomicUsize,
    seen: Mutex<Instant>,
    overflow: Notify,
}

impl Link {
    fn heard(&self) {
        *self.seen.lock().unwrap() = Instant::now();
    }
}

/// The sending side of a socket. Never blocks: a slow peer only fills its own
/// queue, and dropping the last sender ends the socket.
#[derive(Clone)]
struct Outbox {
    tx: mpsc::UnboundedSender<Message>,
    link: Arc<Link>,
}

impl Outbox {
    fn new() -> (Self, mpsc::UnboundedReceiver<Message>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let link = Arc::new(Link {
            queued: AtomicUsize::new(0),
            seen: Mutex::new(Instant::now()),
            overflow: Notify::new(),
        });
        (Self { tx, link }, rx)
    }

    fn frame(&self, frame: Bytes) {
        let len = frame.len();
        if self.link.queued.fetch_add(len, Ordering::Relaxed) + len > MAX_QUEUED {
            self.link.overflow.notify_one();
            return;
        }
        // A closed receiver means the socket is already on its way out.
        let _ = self.tx.send(Message::Binary(frame));
    }

    fn control(&self, message: Value) {
        let _ = self.tx.send(Message::Text(message.to_string().into()));
    }

    fn close(&self, code: u16, reason: &'static str) {
        let _ = self.tx.send(close_message(code, reason));
    }
}

fn close_message(code: u16, reason: &'static str) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }))
}

/// Run one socket until either side ends it, goes silent or falls too far behind.
async fn run_socket(
    socket: WebSocket,
    mut rx: mpsc::UnboundedReceiver<Message>,
    link: Arc<Link>,
    mut on_frame: impl FnMut(Bytes),
) {
    let (mut sink, mut stream) = socket.split();
    let mut writer = pin!(async {
        let mut ping = interval(PING_EVERY);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                message = rx.recv() => {
                    let Some(message) = message else { break };
                    let closing = matches!(message, Message::Close(_));
                    let len = match &message {
                        Message::Binary(frame) => frame.len(),
                        _ => 0,
                    };
                    if sink.send(message).await.is_err() || closing {
                        break;
                    }
                    link.queued.fetch_sub(len, Ordering::Relaxed);
                }
                _ = ping.tick() => {
                    if sink.send(Message::Ping(Bytes::new())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    let mut reader = pin!(async {
        while let Some(Ok(message)) = stream.next().await {
            link.heard();
            match message {
                Message::Binary(frame) => on_frame(frame),
                Message::Close(_) => break,
                _ => {}
            }
        }
    });
    let idle = async {
        loop {
            let deadline = *link.seen.lock().unwrap() + IDLE_LIMIT;
            if Instant::now() >= deadline {
                break;
            }
            sleep_until(deadline).await;
        }
    };
    tokio::select! {
        () = &mut writer => {
            // Let the peer read the close frame before the connection drops.
            let _ = timeout(CLOSE_GRACE, reader).await;
        }
        () = &mut reader => {}
        () = idle => {}
        () = link.overflow.notified() => {}
    }
}

enum KeyState {
    Unknown,
    Known(RoomKey),
    /// The key did not open a frame, or the frame made no sense.
    Unusable,
}

struct Guest {
    outbox: Outbox,
    browser: bool,
    /// Snapshot chunks since the last `welcome` and the broadcasts among them,
    /// held until the final chunk or any other frame for this guest.
    joining: Option<Vec<Bytes>>,
}

fn is_broadcast(frame: &Bytes) -> bool {
    frame.starts_with(&[0; PEER_LEN])
}

impl Guest {
    /// Pass on a frame addressed to this guest, cutting its snapshot down to
    /// the tail. `false`: the frame could not be read and went out as it was.
    fn deliver(&mut self, peer: u32, key: &RoomKey, frame: Bytes) -> bool {
        let text = frame.get(PEER_LEN..).and_then(|sealed| key.open(sealed));
        let head = text
            .as_deref()
            .and_then(|text| serde_json::from_slice::<FrameHead>(text).ok());
        let Some(head) = head else {
            self.release();
            self.outbox.frame(frame);
            return false;
        };
        if head.t == "snapshot-chunk" && self.joining.is_some() {
            self.pass(frame);
            let Some(held) = self.joining.as_mut().filter(|_| head.last) else {
                return true;
            };
            let (live, chunks): (Vec<_>, Vec<_>) = held.iter().cloned().partition(is_broadcast);
            if chunks.iter().map(Bytes::len).sum::<usize>() > TAIL_BYTES {
                let tail = snapshot_tail(key, &chunks).and_then(|text| key.seal(peer, text));
                let Some(tail) = tail else {
                    self.release();
                    return false;
                };
                held.clear();
                held.push(tail);
                held.extend(live);
            }
            self.release();
            return true;
        }
        // Any other frame ends a snapshot that never said it was final: what
        // was held goes out unchanged, ahead of it.
        self.release();
        let welcome = head.t == "welcome";
        self.outbox.frame(frame);
        if welcome {
            // The page shows it is joining, and takes the single final chunk
            // cut from what follows as the complete snapshot.
            self.joining = Some(Vec::new());
        }
        true
    }

    /// Send a frame, or hold it behind the snapshot chunks already held.
    fn pass(&mut self, frame: Bytes) {
        let Some(held) = &mut self.joining else {
            self.outbox.frame(frame);
            return;
        };
        held.push(frame);
        // No final chunk in sight: stop holding, as the outbox would.
        if held.iter().map(Bytes::len).sum::<usize>() > MAX_QUEUED {
            self.release();
        }
    }

    /// Send whatever was held back, in order.
    fn release(&mut self) {
        for chunk in self.joining.take().into_iter().flatten() {
            self.outbox.frame(chunk);
        }
    }
}

struct RoomState {
    guests: HashMap<u32, Guest>,
    last_peer: u32,
    key: KeyState,
    closed: bool,
}

struct Room {
    host: Outbox,
    state: Mutex<RoomState>,
}

impl Room {
    fn host_frame(&self, frame: Bytes) {
        let Some(peer) = frame.first_chunk::<PEER_LEN>() else {
            return;
        };
        let peer = u32::from_be_bytes(*peer);
        let state = &mut *self.state.lock().unwrap();
        if peer == 0 {
            for guest in state.guests.values_mut() {
                guest.pass(frame.clone());
            }
            return;
        }
        let Some(guest) = state.guests.get_mut(&peer) else {
            return;
        };
        match &state.key {
            KeyState::Known(key) if guest.browser => {
                if !guest.deliver(peer, key, frame) {
                    eprintln!("omp-deck: relay: cannot read a room's frames; relaying them as is");
                    state.key = KeyState::Unusable;
                    for guest in state.guests.values_mut() {
                        guest.release();
                    }
                }
            }
            _ => guest.outbox.frame(frame),
        }
    }

    fn guest_frame(&self, peer: u32, frame: &Bytes) {
        if frame.len() < PEER_LEN {
            return;
        }
        let mut frame = frame.to_vec();
        frame[..PEER_LEN].copy_from_slice(&peer.to_be_bytes());
        self.host.frame(frame.into());
    }
}

pub struct Relay {
    omp: Arc<dyn Omp>,
    rooms: Mutex<HashMap<String, Arc<Room>>>,
    opened: Notify,
    http: reqwest::Client,
    web: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    Host,
    Guest,
}

#[derive(Deserialize)]
struct RoomQuery {
    role: Role,
}

impl Relay {
    pub fn new(omp: Arc<dyn Omp>) -> Result<Arc<Self>, reqwest::Error> {
        Self::with_web(omp, WEB_CLIENT.to_string())
    }

    fn with_web(omp: Arc<dyn Omp>, web: String) -> Result<Arc<Self>, reqwest::Error> {
        Ok(Arc::new(Self {
            omp,
            rooms: Mutex::default(),
            opened: Notify::new(),
            http: reqwest::Client::builder().timeout(WEB_TIMEOUT).build()?,
            web,
        }))
    }

    /// Serve until dropped.
    pub async fn serve(self: Arc<Self>, listener: tokio::net::TcpListener) -> std::io::Result<()> {
        let router = Router::new()
            .route("/r/{room}", get(room))
            .route("/", get(web_root))
            .route("/{file}", get(web_file))
            .with_state(self.clone());
        tokio::select! {
            result = axum::serve(listener, router) => result,
            () = self.learn_keys() => Ok(()),
        }
    }

    async fn host(&self, id: String, mut socket: WebSocket) {
        let (outbox, rx) = Outbox::new();
        let link = outbox.link.clone();
        let room = Arc::new(Room {
            host: outbox,
            state: Mutex::new(RoomState {
                guests: HashMap::new(),
                last_peer: 0,
                key: KeyState::Unknown,
                closed: false,
            }),
        });
        let added = match self.rooms.lock().unwrap().entry(id.clone()) {
            Entry::Occupied(_) => false,
            Entry::Vacant(slot) => {
                slot.insert(room.clone());
                true
            }
        };
        if !added {
            let taken = close_message(4009, "a host is already connected for this room");
            let _ = socket.send(taken).await;
            return;
        }
        self.opened.notify_one();
        run_socket(socket, rx, link, |frame| room.host_frame(frame)).await;
        self.rooms.lock().unwrap().remove(&id);
        let mut state = room.state.lock().unwrap();
        state.closed = true;
        for (_, mut guest) in state.guests.drain() {
            guest.release();
            guest.outbox.control(json!({"t": "room-closed"}));
            guest.outbox.close(4001, "room closed");
        }
    }

    async fn guest(&self, id: &str, browser: bool, mut socket: WebSocket) {
        let (outbox, rx) = Outbox::new();
        let link = outbox.link.clone();
        let room = self.rooms.lock().unwrap().get(id).cloned();
        let joined = room.and_then(|room| {
            let mut state = room.state.lock().unwrap();
            if state.closed {
                return None;
            }
            state.last_peer += 1;
            let peer = state.last_peer;
            let guest = Guest {
                outbox,
                browser,
                joining: None,
            };
            state.guests.insert(peer, guest);
            drop(state);
            Some((room, peer))
        });
        let Some((room, peer)) = joined else {
            let _ = socket.send(close_message(4004, "no such room")).await;
            return;
        };
        room.host.control(json!({"t": "peer-joined", "peer": peer}));
        run_socket(socket, rx, link, |frame| room.guest_frame(peer, &frame)).await;
        if room.state.lock().unwrap().guests.remove(&peer).is_some() {
            room.host.control(json!({"t": "peer-left", "peer": peer}));
        }
    }

    /// Ask `omp` for the key of each room that opens. A host lists itself
    /// shortly after it connects, so the first answers may come too early.
    async fn learn_keys(&self) {
        let mut known = HashMap::new();
        loop {
            self.opened.notified().await;
            for _ in 0..LEARN_ATTEMPTS {
                sleep(LEARN_EVERY).await;
                if self.learn_once(&mut known).await {
                    break;
                }
            }
        }
    }

    /// `known` maps a listed host's room, by instance and generation, to its
    /// id and key. Returns whether no open room is left without a key.
    async fn learn_once(&self, known: &mut HashMap<(String, u64), (String, Vec<u8>)>) -> bool {
        let Ok(hosts) = self.omp.list().await else {
            return false;
        };
        known.retain(|(instance, generation), _| {
            hosts
                .iter()
                .any(|h| h.instance_id == *instance && h.generation == *generation)
        });
        for host in hosts.into_iter().filter(|h| h.relay_connected) {
            let Entry::Vacant(slot) = known.entry((host.instance_id, host.generation)) else {
                continue;
            };
            let link = self.omp.link(&slot.key().0, Access::View).await;
            if let Some(room) = link.ok().as_deref().and_then(parse_room_link) {
                slot.insert(room);
            }
        }
        let rooms = self.rooms.lock().unwrap();
        let mut complete = true;
        for (id, room) in rooms.iter() {
            let mut state = room.state.lock().unwrap();
            if !matches!(state.key, KeyState::Unknown) {
                continue;
            }
            let key = known.values().find(|(known_id, _)| known_id == id);
            match key.and_then(|(_, key)| RandomizedNonceKey::new(&AES_256_GCM, key).ok()) {
                Some(key) => state.key = KeyState::Known(RoomKey(key)),
                None => complete = false,
            }
        }
        complete
    }

    /// One file of the public web client, in whatever encoding the browser takes.
    async fn web_page(&self, file: &str, headers: &HeaderMap) -> Result<Response, reqwest::Error> {
        let mut request = self.http.get(format!("{}/{file}", self.web));
        if let Some(accepted) = headers.get(header::ACCEPT_ENCODING) {
            request = request.header(header::ACCEPT_ENCODING, accepted);
        }
        let page = request.send().await?;
        let status = page.status();
        let mut headers = HeaderMap::new();
        for name in [
            header::CONTENT_TYPE,
            header::CONTENT_ENCODING,
            header::CACHE_CONTROL,
            header::VARY,
        ] {
            if let Some(value) = page.headers().get(&name) {
                headers.insert(name, value.clone());
            }
        }
        Ok((status, headers, page.bytes().await?).into_response())
    }
}

fn valid_room_id(id: &str) -> bool {
    (10..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

async fn room(
    State(relay): State<Arc<Relay>>,
    Path(id): Path<String>,
    Query(query): Query<RoomQuery>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if !valid_room_id(&id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    // Browsers always name the page's origin; `omp join` does not, and keeps a
    // full replica of the session, so it gets the whole snapshot.
    let browser = headers.contains_key(header::ORIGIN);
    upgrade
        .max_message_size(MAX_MESSAGE)
        .max_frame_size(MAX_MESSAGE)
        .on_upgrade(move |socket| async move {
            match query.role {
                Role::Host => relay.host(id, socket).await,
                Role::Guest => relay.guest(&id, browser, socket).await,
            }
        })
}

async fn web_root(state: State<Arc<Relay>>, headers: HeaderMap) -> Response {
    web_file(state, Path(String::new()), headers).await
}

async fn web_file(
    State(relay): State<Arc<Relay>>,
    Path(file): Path<String>,
    headers: HeaderMap,
) -> Response {
    let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.');
    if !file.bytes().all(plain) || file.starts_with('.') {
        return StatusCode::NOT_FOUND.into_response();
    }
    relay.web_page(&file, &headers).await.unwrap_or_else(|e| {
        let message = format!("cannot fetch the collab web client: {}", e.without_url());
        (StatusCode::BAD_GATEWAY, message).into_response()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Host, parse_hosts};
    use crate::omp::OmpError;
    use async_trait::async_trait;
    use std::path::Path as FsPath;
    use tokio::net::TcpStream;
    use tokio_tungstenite::tungstenite::Message as Frame;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

    const ROOM: &str = "room-0123456789";
    const KEY: [u8; 32] = [7; 32];

    type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

    /// Lists one connected host whose link carries `key` for [`ROOM`].
    struct FakeOmp {
        key: [u8; 32],
    }

    #[async_trait]
    impl Omp for FakeOmp {
        async fn models(&self, _refresh: bool) -> Result<Vec<String>, OmpError> {
            unreachable!()
        }
        async fn list(&self) -> Result<Vec<Host>, OmpError> {
            let json = r#"{"hosts":[{"instanceId":"i","generation":1,"relayConnected":true}]}"#;
            Ok(parse_hosts(json).unwrap())
        }
        async fn link(&self, _instance_id: &str, access: Access) -> Result<String, OmpError> {
            assert_eq!(access, Access::View);
            let key = BASE64_URL_SAFE_NO_PAD.encode(self.key);
            Ok(format!("https://deck.test/#deck.test/r/{ROOM}.{key}"))
        }
        async fn start(&self, _cwd: &FsPath, _model: Option<&str>) -> Result<(), OmpError> {
            unreachable!()
        }
        async fn stop(&self, _pid: u32) -> Result<(), OmpError> {
            unreachable!()
        }
        async fn resume(&self, _cwd: &FsPath, _session_id: &str) -> Result<(), OmpError> {
            unreachable!()
        }
        fn spawn_direct(
            &self,
            _cwd: &FsPath,
            _model: Option<&str>,
            _resume: Option<&str>,
        ) -> Result<tokio::process::Child, OmpError> {
            unreachable!()
        }
    }

    struct Setup {
        relay: Arc<Relay>,
        address: String,
    }

    impl Setup {
        async fn new(key: [u8; 32]) -> Self {
            Self::with_web(key, "http://127.0.0.1:1").await
        }

        async fn with_web(key: [u8; 32], web: &str) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let relay = Relay::with_web(Arc::new(FakeOmp { key }), web.into()).unwrap();
            tokio::spawn(relay.clone().serve(listener));
            Self { relay, address }
        }

        async fn connect(&self, role: &str, browser: bool) -> Client {
            let url = format!("ws://{}/r/{ROOM}?role={role}", self.address);
            let mut request = url.into_client_request().unwrap();
            if browser {
                let origin = "https://deck.test".parse().unwrap();
                request.headers_mut().insert(header::ORIGIN, origin);
            }
            connect_async(request).await.unwrap().0
        }

        /// A host whose room key the relay has already looked up.
        async fn host(&self) -> Client {
            let host = self.connect("host", false).await;
            while !self.relay.learn_once(&mut HashMap::new()).await
                || self.relay.rooms.lock().unwrap().is_empty()
            {
                sleep(Duration::from_millis(5)).await;
            }
            host
        }
    }

    fn room_key() -> RoomKey {
        RoomKey(RandomizedNonceKey::new(&AES_256_GCM, &KEY).unwrap())
    }

    async fn next(client: &mut Client) -> Frame {
        loop {
            let frame = timeout(Duration::from_secs(5), client.next()).await;
            match frame.expect("no frame arrived").unwrap().unwrap() {
                Frame::Ping(_) => {}
                frame => return frame,
            }
        }
    }

    async fn next_control(client: &mut Client) -> Value {
        serde_json::from_str(next(client).await.to_text().unwrap()).unwrap()
    }

    async fn next_json(client: &mut Client) -> Value {
        let frame = next(client).await.into_data();
        serde_json::from_slice(&room_key().open(&frame[PEER_LEN..]).unwrap()).unwrap()
    }

    async fn send(host: &mut Client, peer: u32, frame: &Value) {
        let frame = room_key().seal(peer, frame.to_string().into_bytes());
        host.send(Frame::Binary(frame.unwrap())).await.unwrap();
    }

    fn entry(id: usize, text: &str) -> Value {
        json!({"type": "message", "id": id, "message": {
            "role": "toolResult",
            "content": [{"type": "text", "text": text}],
            "details": {"raw": text},
        }})
    }

    /// 500 entries of 10 KB, far more than a tail holds.
    async fn send_snapshot(host: &mut Client, peer: u32) {
        send(host, peer, &json!({"t": "welcome", "entryCount": 500})).await;
        for chunk in 0..10 {
            let entries: Vec<_> = (0..50)
                .map(|i| entry(chunk * 50 + i, &"x".repeat(5000)))
                .collect();
            let frame = json!({"t": "snapshot-chunk", "entries": entries, "final": chunk == 9});
            send(host, peer, &frame).await;
        }
    }

    #[tokio::test]
    async fn a_browser_gets_the_recent_tail_and_then_live_frames() {
        let setup = Setup::new(KEY).await;
        let mut host = setup.host().await;
        let mut guest = setup.connect("guest", true).await;
        assert_eq!(
            next_control(&mut host).await,
            json!({"t": "peer-joined", "peer": 1})
        );
        // Twice: a guest may say hello again on the same socket.
        for _ in 0..2 {
            send_snapshot(&mut host, 1).await;
            send(&mut host, 1, &json!({"t": "ui-request"})).await;
            send(&mut host, 0, &json!({"t": "entry"})).await;

            assert_eq!(next_json(&mut guest).await["t"], "welcome");
            let tail = next_json(&mut guest).await;
            assert_eq!(tail["final"], true);
            let entries = tail["entries"].as_array().unwrap();
            assert!((TAIL_MIN_ENTRIES..=TAIL_ENTRIES).contains(&entries.len()));
            let ids: Vec<_> = entries.iter().map(|e| e["id"].as_u64().unwrap()).collect();
            assert_eq!(ids, (500 - ids.len() as u64..500).collect::<Vec<_>>());
            assert!(tail.to_string().len() < TAIL_BYTES + 1024);
            assert_eq!(next_json(&mut guest).await["t"], "ui-request");
            assert_eq!(next_json(&mut guest).await["t"], "entry");
        }
    }

    #[tokio::test]
    async fn a_terminal_guest_gets_the_whole_snapshot() {
        let setup = Setup::new(KEY).await;
        let mut host = setup.host().await;
        let mut guest = setup.connect("guest", false).await;
        next_control(&mut host).await;
        send_snapshot(&mut host, 1).await;
        assert_eq!(next_json(&mut guest).await["t"], "welcome");
        for chunk in 0..10 {
            let frame = next_json(&mut guest).await;
            assert_eq!(frame["entries"][0], entry(chunk * 50, &"x".repeat(5000)));
        }
    }

    #[tokio::test]
    async fn frames_it_cannot_read_arrive_unchanged_and_in_order() {
        // The wrong key: `omp` sealed the frames with another one.
        let setup = Setup::new([9; 32]).await;
        let mut host = setup.host().await;
        let mut guest = setup.connect("guest", true).await;
        next_control(&mut host).await;
        send_snapshot(&mut host, 1).await;
        assert_eq!(next_json(&mut guest).await["t"], "welcome");
        for chunk in 0..10 {
            assert_eq!(next_json(&mut guest).await["entries"][0]["id"], chunk * 50);
        }

        // The right key, but a snapshot whose last chunk has another shape.
        let setup = Setup::new(KEY).await;
        let mut host = setup.host().await;
        let mut guest = setup.connect("guest", true).await;
        next_control(&mut host).await;
        let big = "x".repeat(TAIL_BYTES);
        let frames = [
            json!({"t": "welcome"}),
            json!({"t": "snapshot-chunk", "entries": [big]}),
            json!({"t": "entry"}),
            json!({"t": "snapshot-chunk", "packed": "?", "final": true}),
            json!({"t": "state"}),
        ];
        for frame in &frames {
            let peer = if frame["t"] == "entry" { 0 } else { 1 };
            send(&mut host, peer, frame).await;
        }
        for frame in &frames {
            assert_eq!(&next_json(&mut guest).await, frame);
        }
    }

    #[tokio::test]
    async fn a_broadcast_amid_the_snapshot_follows_its_tail() {
        let setup = Setup::new(KEY).await;
        let mut host = setup.host().await;
        let mut guest = setup.connect("guest", true).await;
        next_control(&mut host).await;
        let big = "x".repeat(TAIL_BYTES);
        let chunk =
            |id, last| json!({"t": "snapshot-chunk", "entries": [entry(id, &big)], "final": last});
        send(&mut host, 1, &json!({"t": "welcome"})).await;
        send(&mut host, 1, &chunk(0, false)).await;
        send(&mut host, 0, &json!({"t": "entry"})).await;
        send(&mut host, 1, &chunk(1, true)).await;
        assert_eq!(next_json(&mut guest).await["t"], "welcome");
        let tail = next_json(&mut guest).await;
        assert_eq!(tail["entries"][1]["id"], 1);
        assert!(tail.to_string().len() < 2 * CLIP_ENTRY);
        assert_eq!(next_json(&mut guest).await["t"], "entry");
    }

    #[tokio::test]
    async fn the_web_client_is_passed_through_and_nothing_else() {
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let web = format!("http://{}", upstream.local_addr().unwrap());
        let page = async |headers: HeaderMap| {
            let encoding = headers[header::ACCEPT_ENCODING].clone();
            let head = [
                (header::CONTENT_ENCODING, encoding),
                (header::CONTENT_TYPE, "text/javascript".parse().unwrap()),
                (header::SERVER, "upstream".parse().unwrap()),
            ];
            (head, "packed")
        };
        let moved = async || axum::response::Redirect::temporary("/app.js");
        let router = Router::new()
            .route("/app.js", get(page))
            .route("/", get(moved));
        tokio::spawn(async move { axum::serve(upstream, router).await });

        let setup = Setup::with_web(KEY, &web).await;
        let http = reqwest::Client::new();
        let fetch = async |setup: &Setup, path: &str| {
            let request = http.get(format!("http://{}{path}", setup.address));
            request
                .header(header::ACCEPT_ENCODING, "br")
                .send()
                .await
                .unwrap()
        };
        for path in ["/app.js", "/"] {
            let response = fetch(&setup, path).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_ENCODING], "br");
            assert_eq!(response.headers()[header::CONTENT_TYPE], "text/javascript");
            assert!(!response.headers().contains_key(header::SERVER));
            assert_eq!(response.text().await.unwrap(), "packed");
        }
        for path in ["/.env", "/a%2Fb", "/s/share", "/missing.js"] {
            assert_eq!(fetch(&setup, path).await.status(), StatusCode::NOT_FOUND);
        }
        let short = format!("ws://{}/r/short?role=guest", setup.address);
        assert!(connect_async(short).await.is_err());

        let offline = Setup::new(KEY).await;
        let response = fetch(&offline, "/app.js").await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert!(!response.text().await.unwrap().contains("127.0.0.1"));
    }

    #[tokio::test]
    async fn a_snapshot_without_a_final_chunk_is_not_held_back() {
        let setup = Setup::new(KEY).await;
        let mut host = setup.host().await;
        let mut guest = setup.connect("guest", true).await;
        next_control(&mut host).await;
        let frames = [
            json!({"t": "welcome"}),
            json!({"t": "snapshot-chunk", "entries": [entry(0, "a")]}),
            json!({"t": "ui-request"}),
            json!({"t": "welcome"}),
            json!({"t": "snapshot-chunk", "entries": [entry(1, "b")]}),
            json!({"t": "welcome"}),
            json!({"t": "snapshot-chunk", "entries": [entry(2, "c")], "final": true}),
        ];
        for frame in &frames {
            send(&mut host, 1, frame).await;
        }
        for frame in &frames {
            assert_eq!(&next_json(&mut guest).await, frame);
        }
    }

    #[tokio::test]
    async fn rooms_follow_the_public_relay_contract() {
        let setup = Setup::new(KEY).await;
        let close_code = |frame| match frame {
            Frame::Close(Some(close)) => u16::from(close.code),
            other => panic!("expected a close frame, got {other:?}"),
        };
        let mut early = setup.connect("guest", true).await;
        assert_eq!(close_code(next(&mut early).await), 4004);

        let mut host = setup.host().await;
        let mut second = setup.connect("host", false).await;
        assert_eq!(close_code(next(&mut second).await), 4009);

        let mut one = setup.connect("guest", true).await;
        next_control(&mut host).await;
        let mut two = setup.connect("guest", false).await;
        assert_eq!(next_control(&mut host).await["peer"], 2);
        two.send(Frame::Binary(Bytes::from_static(b"\0\0\0\0sealed")))
            .await
            .unwrap();
        assert_eq!(&next(&mut host).await.into_data()[..], b"\0\0\0\x02sealed");
        two.close(None).await.unwrap();
        assert_eq!(
            next_control(&mut host).await,
            json!({"t": "peer-left", "peer": 2})
        );

        drop(host);
        assert_eq!(next_control(&mut one).await, json!({"t": "room-closed"}));
        assert_eq!(close_code(next(&mut one).await), 4001);
        // The same room can be hosted again, as a reconnecting host does.
        setup.host().await;
    }

    #[test]
    fn clipping_keeps_small_entries_and_cuts_bulk_on_char_boundaries() {
        let small = entry(1, "short").to_string();
        assert_eq!(clip_entry(&small), small);

        let clipped: Value =
            serde_json::from_str(&clip_entry(&entry(1, &"あ".repeat(5000)).to_string())).unwrap();
        let message = &clipped["message"];
        assert!(message.get("details").is_none());
        let text = message["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("ああ") && text.ends_with("ああ"));
        assert!(text.len() < CLIP_TEXT + 100);

        let prompt = json!({"type": "message", "message": {"role": "user", "content": [
            {"type": "text", "text": "y".repeat(9000)},
            {"type": "image", "mimeType": "image/png", "data": "A".repeat(9000)},
        ]}});
        let clipped: Value = serde_json::from_str(&clip_entry(&prompt.to_string())).unwrap();
        let content = &clipped["message"]["content"];
        assert_eq!(content[0], prompt["message"]["content"][0]);
        assert_eq!(content[1]["type"], "text");
    }

    #[test]
    fn room_links_of_both_shapes_are_parsed() {
        let view = BASE64_URL_SAFE_NO_PAD.encode([1; 32]);
        let control = BASE64_URL_SAFE_NO_PAD.encode([1; 48]);
        for link in [
            format!("https://my.omp.sh/#abc.{view}"),
            format!("https://deck.ts.net:7466/#deck.ts.net:7466/r/abc.{control}"),
        ] {
            assert_eq!(parse_room_link(&link), Some(("abc".into(), vec![1; 32])));
        }
        assert_eq!(parse_room_link("https://my.omp.sh/#abc.short"), None);
        assert_eq!(parse_room_link("https://my.omp.sh/"), None);
    }
}
