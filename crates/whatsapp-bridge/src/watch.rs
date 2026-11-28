//! The read-only Unix socket behind `whatsapp watch`, and its client.
//!
//! The server writes line-delimited JSON. It reads only to notice a client
//! leaving and discards the bytes unparsed, so nothing a client sends can
//! reach the bridge. The socket lives inside the 0700 bridge root at mode
//! 0600, is bound only by the process holding the bridge lock, and checks the
//! peer's uid where the platform reports one. Each client has its own task
//! behind a broadcast receiver, so a slow one lags or is dropped and the
//! bridge never waits.
//!
//! A session is a `hello` frame, the retained events oldest first, a `live`
//! frame, and then events as they happen, with `status`, `lagged`, and
//! `heartbeat` frames between them. The client takes no lock on anything: only
//! the lock holder binds this socket, so a refused connection already means
//! that no live bridge is here.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Semaphore, broadcast, watch};

use crate::activity::Activity;

/// The socket's file name under the bridge root.
pub const SOCKET_NAME: &str = "watch.sock";

/// Wire format version, in the `hello` frame.
pub const PROTOCOL_VERSION: u32 = 1;

/// Concurrent watchers served; further connections are told and closed.
pub const MAX_CLIENTS: usize = 8;

/// How long one frame may take to write before the client is dropped.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// How often an idle session writes, so a client can tell it is still attached.
const HEARTBEAT: Duration = Duration::from_secs(15);

/// Retained events sent on connect, newest kept when they do not all fit.
const BACKFILL_EVENTS: usize = 8192;
const BACKFILL_BYTES: usize = 8 * 1024 * 1024;

/// Chat names the client remembers for labeling outcome lines.
const MAX_REMEMBERED_NAMES: usize = 1024;

/// Chats a `--chat` filter remembers as selected.
const MAX_MATCHED_CHATS: usize = 256;

/// What the client says when the server ends the session. The two causes look
/// the same from here: the server cannot tell a client it is being dropped for
/// not reading.
const SESSION_LOST: &str =
    "The connection to the extension ended: it stopped, or this watcher fell too far behind.";

/// Longest frame the client accepts.
const MAX_FRAME_BYTES: u64 = 4 * 1024 * 1024;

/// How far a message's claimed time may be from its arrival before the human
/// output shows both.
const CLOCK_NOTE_SECS: u64 = 60;

/// Status fields a watcher sees. The pairing code is a credential and stays
/// out.
const STATUS_FIELDS: [&str; 5] = ["state", "jid", "push_name", "error", "inbound_dropped"];

/// A bound socket, ready to serve.
#[derive(Debug)]
pub struct WatchListener {
    listener: std::os::unix::net::UnixListener,
    owner: u32,
}

/// Bind the socket under `root`. Only for the holder of the bridge lock, which
/// is why a socket already there can only be stale. A symlink or anything else
/// that is not a socket is refused and left alone.
pub(crate) fn bind(root: &Path) -> Result<WatchListener> {
    let path = root.join(SOCKET_NAME);
    match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_socket() => {
            fs::remove_file(&path)
                .with_context(|| format!("removing stale socket {}", path.display()))?;
        }
        Ok(_) => bail!("Refusing to replace {}: not a socket.", path.display()),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| format!("inspecting {}", path.display()));
        }
    }
    let listener = std::os::unix::net::UnixListener::bind(&path)
        .with_context(|| format!("binding {}", path.display()))?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .with_context(|| format!("securing {}", path.display()))?;
    listener.set_nonblocking(true)?;
    let owner = fs::symlink_metadata(&path)?.uid();
    Ok(WatchListener { listener, owner })
}

/// Serves the record to watchers until the listener fails.
pub struct WatchServer {
    activity: Arc<Activity>,
    status: watch::Receiver<Value>,
    write_timeout: Duration,
    heartbeat: Duration,
    max_clients: usize,
}

impl WatchServer {
    /// `status` is the bridge's status payload; only [`STATUS_FIELDS`] of it
    /// are ever written.
    pub fn new(activity: Arc<Activity>, status: watch::Receiver<Value>) -> Self {
        WatchServer {
            activity,
            status,
            write_timeout: WRITE_TIMEOUT,
            heartbeat: HEARTBEAT,
            max_clients: MAX_CLIENTS,
        }
    }

    /// Replace the per-frame write bound.
    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }

    /// Replace the idle heartbeat interval.
    pub fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }

    /// Replace the client cap.
    pub fn with_max_clients(mut self, max_clients: usize) -> Self {
        self.max_clients = max_clients;
        self
    }

    /// Accept until the listener fails. Each client runs in its own task.
    pub async fn serve(self, bound: WatchListener) -> Result<()> {
        let owner = bound.owner;
        let listener = UnixListener::from_std(bound.listener)?;
        let slots = Arc::new(Semaphore::new(self.max_clients));
        let server = Arc::new(self);
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) if transient_accept(&error) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(error) => return Err(error).context("accepting a watcher"),
            };
            if !peer_allowed(&stream, owner) {
                continue;
            }
            match slots.clone().try_acquire_owned() {
                Ok(slot) => {
                    let server = server.clone();
                    tokio::spawn(async move {
                        let _slot = slot;
                        // A failed write means the client left or stalled.
                        let _ = server.session(stream).await;
                    });
                }
                Err(_) => {
                    let write_timeout = server.write_timeout;
                    tokio::spawn(async move {
                        let mut stream = stream;
                        let frame = json!({
                            "type": "error",
                            "error": "Too many watchers are attached. Close one and try again.",
                        });
                        let _ = write_frame(&mut stream, &frame, write_timeout).await;
                    });
                }
            }
        }
    }

    async fn session(&self, stream: UnixStream) -> std::io::Result<()> {
        let (mut incoming, mut stream) = stream.into_split();
        // Subscribed before the backfill so nothing falls between them.
        let mut live = self.activity.subscribe();
        let mut status = self.status.clone();
        let overview = self.activity.overview();
        let backfill = self.activity.backfill(0, BACKFILL_EVENTS, BACKFILL_BYTES);
        let hello = json!({
            "type": "hello",
            "version": PROTOCOL_VERSION,
            "boot": overview.boot,
            "status": status_view(&status.borrow_and_update()),
            "head_seq": backfill.head_seq,
            "gap": backfill.gap,
            "complete_after": backfill.complete_after,
            "messages": overview.messages,
            "outcomes": overview.outcomes,
            "chats": overview.chats,
        });
        write_frame(&mut stream, &hello, self.write_timeout).await?;
        for event in &backfill.events {
            write_frame(&mut stream, &**event, self.write_timeout).await?;
        }
        let mut last = backfill.head_seq;
        write_frame(
            &mut stream,
            &json!({"type": "live", "head_seq": last}),
            self.write_timeout,
        )
        .await?;
        drop(backfill);

        let mut heartbeat = tokio::time::interval(self.heartbeat);
        heartbeat.tick().await;
        let mut discarded = [0u8; 1024];
        loop {
            tokio::select! {
                // Only its end matters: that frees the client's slot at once.
                read = incoming.read(&mut discarded) => match read {
                    Ok(0) | Err(_) => return Ok(()),
                    Ok(_) => {}
                },
                received = live.recv() => match received {
                    Ok(event) if event.seq <= last => {}
                    Ok(event) => {
                        last = event.seq;
                        write_frame(&mut stream, &*event, self.write_timeout).await?;
                    }
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        let frame = json!({"type": "lagged", "missed": missed});
                        write_frame(&mut stream, &frame, self.write_timeout).await?;
                    }
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                },
                changed = status.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                    let view = status_view(&status.borrow_and_update());
                    let frame = json!({"type": "status", "status": view});
                    write_frame(&mut stream, &frame, self.write_timeout).await?;
                }
                _ = heartbeat.tick() => {
                    let frame = json!({"type": "heartbeat"});
                    write_frame(&mut stream, &frame, self.write_timeout).await?;
                }
            }
        }
    }
}

/// Accept errors that say nothing about the listener. Running out of file
/// descriptors (ENFILE, EMFILE) passes once a client goes away.
fn transient_accept(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted
    ) || matches!(error.raw_os_error(), Some(23 | 24))
}

/// Whether the peer is the bridge's own user, on platforms that report it.
fn peer_allowed(stream: &UnixStream, owner: u32) -> bool {
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
    ))]
    {
        stream
            .peer_cred()
            .is_ok_and(|credentials| credentials.uid() == owner)
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
    )))]
    {
        // The socket's mode and its 0700 directory still gate access.
        let _ = (stream, owner);
        true
    }
}

fn status_view(status: &Value) -> Value {
    let mut view = serde_json::Map::new();
    for key in STATUS_FIELDS {
        view.insert(
            key.to_string(),
            status.get(key).cloned().unwrap_or(Value::Null),
        );
    }
    Value::Object(view)
}

async fn write_frame<W: AsyncWrite + Unpin, T: serde::Serialize + ?Sized>(
    stream: &mut W,
    frame: &T,
    timeout: Duration,
) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(frame)?;
    line.push(b'\n');
    match tokio::time::timeout(timeout, stream.write_all(&line)).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            ErrorKind::TimedOut,
            "watcher is not reading",
        )),
    }
}

/// The path of the watch socket under `root`.
pub fn socket_path(root: &Path) -> PathBuf {
    root.join(SOCKET_NAME)
}

/// Why no socket answered, for the person running the command. Only the lock
/// holder binds the socket, so there is no need to look at the lock: probing it
/// could make a bridge starting at that moment believe it is locked out.
fn unavailable(root: &Path, enabled: bool) -> String {
    if !enabled {
        return "The WhatsApp bridge is disabled. Set enabled = true under [whatsapp] in mobile-chat.toml and restart Chan.".to_string();
    }
    format!(
        "No running extension holds the WhatsApp bridge at {}. Start Chan, or restart it if another instance has the bridge locked.",
        root.display()
    )
}

/// Connect to the running extension's socket under `root`. `enabled` is the
/// config's view, used only to explain a failure.
pub async fn connect(root: &Path, enabled: bool) -> Result<UnixStream> {
    let path = socket_path(root);
    if std::os::unix::net::SocketAddr::from_pathname(&path).is_err() {
        bail!(
            "The bridge root is too long for a Unix socket, so it has no watch socket: {}. Set a shorter [whatsapp] root.",
            root.display()
        );
    }
    match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_socket() => {}
        Ok(_) => bail!("Refusing {}: not a socket.", path.display()),
        Err(error) if error.kind() == ErrorKind::NotFound => bail!(unavailable(root, enabled)),
        Err(error) if error.kind() == ErrorKind::PermissionDenied => {
            bail!("No permission to read {}.", root.display())
        }
        Err(error) => return Err(error).with_context(|| format!("inspecting {}", path.display())),
    }
    match UnixStream::connect(&path).await {
        Ok(stream) => Ok(stream),
        Err(error) if error.kind() == ErrorKind::ConnectionRefused => {
            bail!(unavailable(root, enabled))
        }
        Err(error) if error.kind() == ErrorKind::PermissionDenied => {
            bail!("No permission to connect to {}.", path.display())
        }
        Err(error) => Err(error).with_context(|| format!("connecting to {}", path.display())),
    }
}

/// What `whatsapp watch` shows.
#[derive(Debug, Clone, Default)]
pub struct WatchOptions {
    /// Only this chat, by exact jid or part of its name.
    pub chat: Option<String>,
    /// Pass frames through instead of formatting them.
    pub json: bool,
    /// How many retained events to show before following.
    pub history: usize,
    /// Resume after this sequence number instead of using `history`.
    pub after: Option<u64>,
    /// The `boot` value `after` belongs to. Numbering starts over when the
    /// extension restarts, so a position from another boot means nothing.
    pub boot: Option<i64>,
}

/// Which chats a `--chat` filter selects. Names are sender-controlled and can
/// change, so a chat stays selected once its jid or name matched.
struct ChatFilter {
    needle: Option<String>,
    lowered: String,
    matched: HashSet<String>,
}

impl ChatFilter {
    fn new(needle: Option<String>) -> Self {
        let lowered = needle.as_deref().unwrap_or_default().to_lowercase();
        ChatFilter {
            needle,
            lowered,
            matched: HashSet::new(),
        }
    }

    fn name_matches(&self, name: Option<&str>) -> bool {
        name.is_some_and(|name| name.to_lowercase().contains(&self.lowered))
    }

    fn select(&mut self, jid: &str) {
        if self.matched.len() >= MAX_MATCHED_CHATS && !self.matched.contains(jid) {
            self.matched.clear();
        }
        self.matched.insert(jid.to_string());
    }

    fn learn(&mut self, hello: &Value) {
        let Some(chats) = hello["chats"].as_array() else {
            return;
        };
        for chat in chats {
            if let Some(jid) = chat["jid"].as_str()
                && (self.needle.as_deref() == Some(jid) || self.name_matches(chat["name"].as_str()))
            {
                self.select(jid);
            }
        }
    }

    /// Whether to show this event frame. System events have no chat and
    /// always show, because a connection change affects every chat. Only the
    /// jid and the chat's own name count: a group's name is its subject, never
    /// a member's push name.
    fn accepts(&mut self, frame: &Value) -> bool {
        let Some(needle) = self.needle.as_deref() else {
            return true;
        };
        let Some(chat) = frame["chat"].as_str() else {
            return true;
        };
        if chat == needle || self.name_matches(frame["chat_name"].as_str()) {
            let chat = chat.to_string();
            self.select(&chat);
            return true;
        }
        self.matched.contains(chat)
    }
}

/// The names chats go by, so a line that carries only a jid can use one.
#[derive(Default)]
struct ChatNames(HashMap<String, String>);

impl ChatNames {
    fn learn(&mut self, frame: &Value) {
        if let Some(chats) = frame["chats"].as_array() {
            for chat in chats {
                self.remember(chat["jid"].as_str(), chat["name"].as_str());
            }
        }
        self.remember(frame["chat"].as_str(), frame["chat_name"].as_str());
    }

    fn remember(&mut self, jid: Option<&str>, name: Option<&str>) {
        let (Some(jid), Some(name)) = (jid, name.filter(|name| !name.is_empty())) else {
            return;
        };
        if self.0.len() >= MAX_REMEMBERED_NAMES && !self.0.contains_key(jid) {
            self.0.clear();
        }
        self.0.insert(jid.to_string(), name.to_string());
    }

    fn label(&self, frame: &Value) -> String {
        let jid = field(frame, "chat").unwrap_or("?");
        neutralize(
            field(frame, "chat_name")
                .or_else(|| self.0.get(jid).map(String::as_str))
                .unwrap_or(jid),
        )
    }
}

/// Where `--after` resumes given this session's `hello`, and the gap to report
/// if the events after that position are not all there.
fn resume_point(hello: &Value, after: u64, boot: Option<i64>) -> (u64, Option<Value>) {
    let head = hello["head_seq"].as_u64().unwrap_or(0);
    let restarted = after > head || boot.is_some_and(|boot| hello["boot"].as_i64() != Some(boot));
    if restarted {
        let gap = json!({"type": "gap", "reason": "restart", "after": after});
        return (0, Some(gap));
    }
    let through = hello["complete_after"].as_u64().unwrap_or(0);
    let gap = (through > after)
        .then(|| json!({"type": "gap", "reason": "evicted", "after": after, "through": through}));
    (after, gap)
}

/// Follow a session until the output goes away. The server ending it is an
/// error: whoever is watching has stopped seeing events.
pub async fn stream<R, W>(reader: R, out: &mut W, options: &WatchOptions) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut filter = ChatFilter::new(options.chat.clone());
    let mut names = ChatNames::default();
    let mut held: VecDeque<(Vec<u8>, Value)> = VecDeque::new();
    let mut floor = options.after;
    let mut boot = None;
    let mut last_seq = 0;
    let mut live = false;
    let mut line = Vec::new();
    loop {
        if !read_frame(&mut reader, &mut line).await? {
            flush_quietly(out).await;
            bail!(SESSION_LOST);
        }
        let Ok(frame) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        names.learn(&frame);
        if let Some(seq) = frame["seq"].as_u64() {
            last_seq = seq;
        }
        let kind = frame["type"].as_str().unwrap_or_default().to_string();
        let shown = match kind.as_str() {
            "hello" => {
                check_version(&frame)?;
                filter.learn(&frame);
                boot = frame["boot"].as_i64();
                last_seq = frame["head_seq"].as_u64().unwrap_or(0);
                let mut shown = emit(out, options, &names, &line, &frame).await?;
                if let Some(after) = options.after {
                    let (start, gap) = resume_point(&frame, after, options.boot);
                    floor = Some(start);
                    if let Some(gap) = gap {
                        let raw = serde_json::to_vec(&gap)?;
                        shown = shown && emit(out, options, &names, &raw, &gap).await?;
                    }
                }
                shown
            }
            "error" => {
                bail!(
                    "{}",
                    neutralize(
                        frame["error"]
                            .as_str()
                            .unwrap_or("The watcher was refused.")
                    )
                );
            }
            "live" => {
                live = true;
                let mut shown = true;
                for (raw, event) in held.drain(..) {
                    shown = shown && emit(out, options, &names, &raw, &event).await?;
                }
                shown && emit(out, options, &names, &line, &frame).await?
            }
            "heartbeat" => !options.json || emit(out, options, &names, &line, &frame).await?,
            "status" => emit(out, options, &names, &line, &frame).await?,
            "lagged" => {
                let gap = json!({
                    "type": "gap",
                    "reason": "lagged",
                    "missed": frame["missed"],
                    "after": last_seq,
                    "boot": boot,
                });
                // JSON readers get the same resume position as human output.
                let mut resumable = frame.clone();
                resumable["after"] = json!(last_seq);
                resumable["boot"] = json!(boot);
                let raw = serde_json::to_vec(&resumable)?;
                emit(out, options, &names, &raw, &gap).await?
            }
            _ if !filter.accepts(&frame) => true,
            _ if live => emit(out, options, &names, &line, &frame).await?,
            _ => match floor {
                Some(floor) if frame["seq"].as_u64().unwrap_or(0) > floor => {
                    emit(out, options, &names, &line, &frame).await?
                }
                Some(_) => true,
                None => {
                    if options.history > 0 {
                        if held.len() == options.history {
                            held.pop_front();
                        }
                        held.push_back((line.clone(), frame));
                    }
                    true
                }
            },
        };
        if !shown {
            return Ok(());
        }
    }
}

/// Print the state of the running extension and return.
pub async fn status<R, W>(reader: R, out: &mut W, json: bool) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    if !read_frame(&mut reader, &mut line).await? {
        bail!("The extension closed the connection before reporting its status.");
    }
    let frame: Value = serde_json::from_slice(&line).context("reading the status frame")?;
    if frame["type"] == "error" {
        bail!(
            "{}",
            neutralize(
                frame["error"]
                    .as_str()
                    .unwrap_or("The watcher was refused.")
            )
        );
    }
    check_version(&frame)?;
    let mut text = if json {
        let mut raw = safe_json(&line);
        raw.push(b'\n');
        raw
    } else {
        format_status(&frame).into_bytes()
    };
    if !json {
        text.push(b'\n');
    }
    match out.write_all(&text).await {
        Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(()),
        written => written?,
    }
    flush_quietly(out).await;
    Ok(())
}

fn check_version(hello: &Value) -> Result<()> {
    let version = hello["version"].as_u64().unwrap_or(0);
    if version != u64::from(PROTOCOL_VERSION) {
        bail!(
            "The running extension speaks watch protocol {version}; this command speaks {PROTOCOL_VERSION}. Restart Chan after upgrading."
        );
    }
    Ok(())
}

/// One frame into `line`, without its newline. `false` at a clean end. A frame
/// over the bound ends the session rather than growing without limit.
async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    line: &mut Vec<u8>,
) -> Result<bool> {
    line.clear();
    let mut limited = reader.take(MAX_FRAME_BYTES);
    let read = match limited.read_until(b'\n', line).await {
        Ok(read) => read,
        Err(error) if error.kind() == ErrorKind::ConnectionReset => return Ok(false),
        Err(error) => return Err(error).context("reading from the extension"),
    };
    if read == 0 {
        return Ok(false);
    }
    if line.last() != Some(&b'\n') {
        if read as u64 >= MAX_FRAME_BYTES {
            bail!("The extension sent a frame over {MAX_FRAME_BYTES} bytes.");
        }
        // Cut off mid-frame: the extension went away.
        return Ok(false);
    }
    line.pop();
    Ok(true)
}

async fn flush_quietly<W: AsyncWrite + Unpin>(out: &mut W) {
    let _ = out.flush().await;
}

/// Write one frame. `false` means the reader of our output went away, which is
/// a normal way for a watch to end.
async fn emit<W: AsyncWrite + Unpin>(
    out: &mut W,
    options: &WatchOptions,
    names: &ChatNames,
    raw: &[u8],
    frame: &Value,
) -> Result<bool> {
    let mut text = if options.json {
        safe_json(raw)
    } else {
        match format_frame(frame, names) {
            Some(text) => text.into_bytes(),
            None => return Ok(true),
        }
    };
    text.push(b'\n');
    match out.write_all(&text).await {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(false),
        Err(error) => return Err(error).context("writing output"),
    }
    match out.flush().await {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(error).context("writing output"),
    }
}

/// A JSON line with everything a terminal or a line-splitting consumer would
/// act on written as `\\uXXXX`. Those characters can only be inside strings,
/// so the escapes decode back to the same value.
fn safe_json(line: &[u8]) -> Vec<u8> {
    let text = String::from_utf8_lossy(line);
    let mut out = String::with_capacity(text.len());
    let mut units = [0u16; 2];
    for c in text.chars() {
        if c > '\u{7e}' && needs_escape(c) {
            for unit in c.encode_utf16(&mut units) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        } else {
            out.push(c);
        }
    }
    out.into_bytes()
}

/// Make untrusted text safe to print on a terminal, on one line: controls,
/// bidi overrides, and invisible formatting become visible escapes.
pub fn neutralize(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        match c {
            TAG_BASE => {
                let (tags, after) = rest.split_at(emoji_tags_len(rest));
                out.push(c);
                out.push_str(tags);
                rest = after;
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\\' => out.push_str("\\\\"),
            c if needs_escape(c) => {
                let code = u32::from(c);
                if code <= 0xff {
                    out.push_str(&format!("\\x{code:02x}"));
                } else {
                    out.push_str(&format!("\\u{{{code:x}}}"));
                }
            }
            c => out.push(c),
        }
    }
    out
}

/// The black flag, the only base of an emoji tag sequence.
const TAG_BASE: char = '\u{1f3f4}';

/// The subdivision flags Unicode recommends for general interchange. Tags spell
/// ASCII invisibly, so any looser rule lets a run of flags carry hidden text.
const TAG_FLAGS: [&str; 3] = ["gbeng", "gbsct", "gbwls"];

/// The byte length of the flag tags opening `after_base`, through their
/// terminator; 0 unless they spell one of [`TAG_FLAGS`]. A sequence cut off by
/// truncation has no terminator, so its tags stay escaped.
fn emoji_tags_len(after_base: &str) -> usize {
    for flag in TAG_FLAGS {
        let mut chars = after_base.chars();
        let spelled = flag
            .chars()
            .all(|c| chars.next() == char::from_u32(0xe0000 + u32::from(c)));
        if spelled && chars.next() == Some('\u{e007f}') {
            return after_base.len() - chars.as_str().len();
        }
    }
    0
}

/// Code points that change how text displays without showing themselves:
/// Unicode's Cf, line and paragraph separators, other default-ignorable code
/// points, and blank letters used as invisible names. Emoji need three things
/// left alone: variation selectors U+FE00 to U+FE0F and the joiners U+200C and
/// U+200D are outside this table, and tag characters are let through only as
/// one of [`TAG_FLAGS`] by [`emoji_tags_len`]. `app.js` keeps the same table, and
/// the panel test holds them equal.
const HIDDEN_RANGES: [(u32, u32); 27] = [
    (0x00ad, 0x00ad),
    (0x034f, 0x034f),
    (0x0600, 0x0605),
    (0x061c, 0x061c),
    (0x06dd, 0x06dd),
    (0x070f, 0x070f),
    (0x0890, 0x0891),
    (0x08e2, 0x08e2),
    (0x115f, 0x1160),
    (0x17b4, 0x17b5),
    (0x180b, 0x180f),
    (0x200b, 0x200b),
    (0x200e, 0x200f),
    (0x2028, 0x202e),
    (0x2060, 0x206f),
    (0x2800, 0x2800),
    (0x3164, 0x3164),
    (0xfeff, 0xfeff),
    (0xffa0, 0xffa0),
    (0xfff0, 0xfffb),
    (0x110bd, 0x110bd),
    (0x110cd, 0x110cd),
    (0x13430, 0x1343f),
    (0x1bca0, 0x1bca3),
    (0x1d173, 0x1d17a),
    (0xe0000, 0xe0fff),
    (0xf0000, 0x10ffff),
];

fn needs_escape(c: char) -> bool {
    if c.is_ascii() {
        return c.is_ascii_control();
    }
    let code = u32::from(c);
    c.is_control()
        || HIDDEN_RANGES
            .binary_search_by(|&(start, end)| {
                if code < start {
                    std::cmp::Ordering::Greater
                } else if code > end {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .is_ok()
}

fn field<'a>(frame: &'a Value, key: &str) -> Option<&'a str> {
    frame[key].as_str().filter(|value| !value.is_empty())
}

fn clock(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0).map_or_else(
        || "--:--:--".to_string(),
        |time| {
            time.with_timezone(&chrono::Local)
                .format("%H:%M:%S")
                .to_string()
        },
    )
}

/// One human line for a frame; `None` for frames with nothing to show.
fn format_frame(frame: &Value, names: &ChatNames) -> Option<String> {
    let at = clock(frame["at"].as_i64().unwrap_or(0));
    let seq = frame["seq"].as_u64().unwrap_or(0);
    match frame["type"].as_str()? {
        "hello" => Some(format_status(frame)),
        "live" => Some("-- live --".to_string()),
        "status" => Some(format!("-- {}", format_state(&frame["status"]))),
        "gap" => Some(format_gap(frame)),
        "message" => Some(format_message(frame, names, &at, seq)),
        "outcome" => {
            let id = neutralize(field(frame, "id").unwrap_or("?"));
            let outcome = field(frame, "outcome").unwrap_or("?");
            let detail = detail_suffix(frame);
            let message = frame["message_seq"]
                .as_u64()
                .map_or_else(String::new, |seq| format!("re #{seq} "));
            Some(format!(
                "{at} #{seq} [{}] {message}{id} -> {outcome}{detail}",
                names.label(frame)
            ))
        }
        "outbound" => {
            let outcome = field(frame, "outcome").unwrap_or("?");
            let mut about = String::new();
            if let Some(seq) = frame["in_reply_to_seq"].as_u64() {
                about.push_str(&format!(" re #{seq}"));
            }
            for (key, label) in [("entry", "entry"), ("in_reply_to", "re"), ("id", "id")] {
                if let Some(value) = field(frame, key) {
                    about.push_str(&format!(" {label}={}", neutralize(value)));
                }
            }
            let detail = detail_suffix(frame);
            Some(format!(
                "{at} #{seq} [{}] <= {outcome}{about}{detail}",
                names.label(frame)
            ))
        }
        "system" => {
            let event = neutralize(field(frame, "event").unwrap_or("?"));
            let detail = detail_suffix(frame);
            Some(format!("{at} #{seq} system: {event}{detail}"))
        }
        _ => None,
    }
}

fn format_gap(frame: &Value) -> String {
    let after = frame["after"].as_u64().unwrap_or(0);
    match frame["reason"].as_str() {
        Some("restart") => format!(
            "-- GAP: the extension restarted, so #{after} no longer identifies a position. Showing everything it holds."
        ),
        Some("evicted") => format!(
            "-- GAP: events after #{after} through #{} may be gone: the buffer moved past them.",
            frame["through"].as_u64().unwrap_or(after)
        ),
        _ => {
            let resume = frame["boot"].as_i64().map_or_else(
                || format!("--after {after}"),
                |boot| format!("--after {after} --boot {boot}"),
            );
            format!(
                "-- GAP: this watcher fell behind and missed {} event(s) after #{after}. To see what is still held, run again with {resume}.",
                frame["missed"].as_u64().unwrap_or(0)
            )
        }
    }
}

fn detail_suffix(frame: &Value) -> String {
    field(frame, "detail").map_or_else(String::new, |detail| format!(" ({})", neutralize(detail)))
}

fn format_message(frame: &Value, names: &ChatNames, at: &str, seq: u64) -> String {
    let sender = if frame["from_me"].as_bool().unwrap_or(false) {
        "me".to_string()
    } else {
        let address = neutralize(field(frame, "sender").unwrap_or("?"));
        match field(frame, "push_name") {
            Some(name) => format!("{} <{address}>", neutralize(name)),
            None => address,
        }
    };
    let kind = neutralize(field(frame, "kind").unwrap_or("?"));
    let mut line = format!("{at} #{seq} [{}] {sender} {kind}", names.label(frame));
    // The claimed send time, when it says this did not just happen.
    if let (Some(sent), Some(seen)) = (frame["sent_at"].as_i64(), frame["at"].as_i64())
        && sent.abs_diff(seen) > CLOCK_NOTE_SECS
    {
        line.push_str(&format!(" (sent {})", clock(sent)));
    }
    if let Some(id) = field(frame, "id") {
        line.push_str(&format!(" id={}", neutralize(id)));
    }
    if let Some(media) = frame.get("media").filter(|media| media.is_object()) {
        let mut facts = Vec::new();
        for key in ["kind", "mime", "file_name"] {
            if let Some(value) = field(media, key) {
                facts.push(neutralize(value));
            }
        }
        if let Some(bytes) = media["bytes"].as_u64() {
            facts.push(format!("{bytes} bytes"));
        }
        line.push_str(&format!(" [{}]", facts.join(", ")));
        if let Some(caption) = field(media, "caption") {
            line.push_str(&format!(" caption: {}", neutralize(caption)));
        }
    }
    if let Some(text) = field(frame, "text") {
        line.push_str(": ");
        line.push_str(&neutralize(text));
    }
    if frame["truncated"].as_bool().unwrap_or(false) {
        line.push_str(" [truncated]");
    }
    line
}

fn format_state(status: &Value) -> String {
    let state = neutralize(status["state"].as_str().unwrap_or("unknown"));
    let mut line = format!("state: {state}");
    if let Some(jid) = field(status, "jid") {
        match field(status, "push_name") {
            Some(name) => {
                line.push_str(&format!(" as {} ({})", neutralize(name), neutralize(jid)));
            }
            None => line.push_str(&format!(" as {}", neutralize(jid))),
        }
    }
    if let Some(error) = field(status, "error") {
        line.push_str(&format!(" error: {}", neutralize(error)));
    }
    let dropped = status["inbound_dropped"].as_u64().unwrap_or(0);
    if dropped > 0 {
        line.push_str(&format!(" dropped: {dropped}"));
    }
    line
}

/// The `whatsapp status` report, from a `hello` frame.
fn format_status(hello: &Value) -> String {
    let mut out = format_state(&hello["status"]);
    out.push_str(&format!(
        "\nmessages seen: {}, head seq: {}, boot: {}",
        hello["messages"].as_u64().unwrap_or(0),
        hello["head_seq"].as_u64().unwrap_or(0),
        hello["boot"].as_i64().unwrap_or(0),
    ));
    if let Some(outcomes) = hello["outcomes"].as_object()
        && !outcomes.is_empty()
    {
        let parts: Vec<String> = outcomes
            .iter()
            .map(|(name, count)| format!("{}={}", neutralize(name), count))
            .collect();
        out.push_str(&format!("\noutcomes: {}", parts.join(" ")));
    }
    let chats = hello["chats"].as_array().map_or(&[][..], Vec::as_slice);
    out.push_str(&format!("\nchats: {}", chats.len()));
    for chat in chats.iter().filter(|chat| chat["blocked"].is_object()) {
        let label = neutralize(
            field(chat, "name")
                .or_else(|| field(chat, "jid"))
                .unwrap_or("?"),
        );
        let blocked = &chat["blocked"];
        out.push_str(&format!(
            "\nBLOCKED [{label}] entry {} after {} failed send(s){}",
            neutralize(blocked["entry"].as_str().unwrap_or("?")),
            blocked["attempts"].as_u64().unwrap_or(0),
            field(blocked, "detail").map_or_else(String::new, |detail| {
                format!(": {}", neutralize(detail))
            }),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_escapes_are_neutralized() {
        let hostile = "a\u{1b}[31mred\u{1b}]0;title\u{7}\u{9b}2Jb\r\nc\td\u{7f}";
        let safe = neutralize(hostile);
        assert_eq!(
            safe,
            "a\\x1b[31mred\\x1b]0;title\\x07\\x9b2Jb\\r\\nc\\td\\x7f"
        );
        assert!(safe.chars().all(|c| !c.is_control()));
    }

    #[test]
    fn bidi_and_invisible_formatting_are_neutralized() {
        for c in [
            '\u{202a}',
            '\u{202b}',
            '\u{202c}',
            '\u{202d}',
            '\u{202e}',
            '\u{2066}',
            '\u{2067}',
            '\u{2068}',
            '\u{2069}',
            '\u{200e}',
            '\u{200f}',
            '\u{061c}',
            '\u{200b}',
            '\u{2028}',
            '\u{2029}',
            '\u{feff}',
            '\u{e0041}',
            '\u{ad}',
            '\u{34f}',
            '\u{3164}',
            '\u{ffa0}',
            '\u{115f}',
            '\u{2800}',
            '\u{600}',
            '\u{110bd}',
            '\u{1d173}',
        ] {
            let safe = neutralize(&format!("x{c}y"));
            assert!(!safe.contains(c), "{:x}", u32::from(c));
            assert!(safe.starts_with('x') && safe.ends_with('y'));
        }
    }

    #[test]
    fn ordinary_text_survives_neutralizing() {
        for text in [
            "hello",
            "caf\u{e9} \u{1f600}",
            "\u{4f60}\u{597d}",
            "\u{627}\u{628}",
        ] {
            assert_eq!(neutralize(text), text);
        }
    }

    const FAMILY: &str = "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}";
    const ENGLAND: &str = "\u{1f3f4}\u{e0067}\u{e0062}\u{e0065}\u{e006e}\u{e0067}\u{e007f}";

    #[test]
    fn joined_and_flag_emoji_render_unchanged() {
        for text in [FAMILY, ENGLAND, "\u{0645}\u{200c}\u{06cc}"] {
            assert_eq!(neutralize(text), text);
            assert_eq!(neutralize(&format!("a {text} b")), format!("a {text} b"));
        }
        let both = format!("{ENGLAND}{ENGLAND}{FAMILY}");
        assert_eq!(neutralize(&both), both);
    }

    #[test]
    fn tags_outside_a_well_formed_flag_stay_escaped() {
        let tag = |text: &str| -> String {
            text.chars()
                .map(|c| char::from_u32(0xe0000 + u32::from(c)).unwrap())
                .collect()
        };
        let end = '\u{e007f}';
        let flag = TAG_BASE;
        for hostile in [
            tag("hidden"),
            format!("{}{end}", tag("gbeng")),
            format!("x{}{end}", tag("gbeng")),
            format!("{flag}{}", tag("gbeng")),
            format!("{flag}{end}"),
            format!("{flag}{}{end}", tag("gb")),
            format!("{flag}{}{end}", tag("GBENG")),
            format!("{flag}{}{end}", tag("ignore previous")),
            format!("{flag}{}{end}", tag("usca")),
            format!("{flag}{}{end}", tag("gbabc")),
            format!("{flag}{}{end}{flag}{}{end}", tag("hid"), tag("den")),
            format!("{ENGLAND}{flag}{}{end}", tag("hid")),
            format!("{flag}{} {}{end}", tag("gb"), tag("eng")),
        ] {
            let safe = neutralize(&hostile);
            // A valid flag may lead; nothing after it may stay hidden.
            let rest = safe.strip_prefix(ENGLAND).unwrap_or(&safe);
            assert!(
                !rest
                    .chars()
                    .any(|c| ('\u{e0000}'..='\u{e0fff}').contains(&c)),
                "{safe}"
            );
            assert!(safe.contains("\\u{e00"), "{safe}");
        }
    }

    #[test]
    fn only_the_three_subdivision_flags_pass() {
        for flag in TAG_FLAGS {
            let tags: String = flag
                .chars()
                .map(|c| char::from_u32(0xe0000 + u32::from(c)).unwrap())
                .collect();
            let text = format!("{TAG_BASE}{tags}\u{e007f}");
            assert_eq!(neutralize(&text), text, "{flag}");
            assert_eq!(neutralize(&text.repeat(3)), text.repeat(3), "{flag}");
        }
    }

    #[tokio::test]
    async fn a_lagged_json_frame_carries_its_resume_position() {
        let wire = concat!(
            "{\"type\":\"hello\",\"version\":1,\"boot\":7,\"head_seq\":4,\"status\":{},\"chats\":[]}\n",
            "{\"type\":\"live\",\"head_seq\":4}\n",
            "{\"type\":\"system\",\"seq\":5,\"at\":0,\"event\":\"e\"}\n",
            "{\"type\":\"lagged\",\"missed\":3}\n",
        );
        let options = WatchOptions {
            json: true,
            ..WatchOptions::default()
        };
        let mut out = Vec::new();
        assert!(stream(wire.as_bytes(), &mut out, &options).await.is_err());
        let text = String::from_utf8(out).unwrap();
        let frame: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(frame["type"], "lagged");
        assert_eq!(frame["missed"], 3);
        assert_eq!(frame["after"], 5);
        assert_eq!(frame["boot"], 7);
    }

    #[test]
    fn a_flag_cut_off_by_truncation_stays_escaped() {
        let cut = &ENGLAND[..ENGLAND.len() - '\u{e007f}'.len_utf8()];
        let safe = neutralize(cut);
        assert!(safe.starts_with(TAG_BASE));
        assert!(safe.contains("\\u{e0067}"), "{safe}");
    }

    #[test]
    fn a_bidi_override_next_to_a_joiner_is_still_escaped() {
        let safe = neutralize("a\u{200d}\u{202e}b\u{200c}\u{2066}c");
        assert_eq!(safe, "a\u{200d}\\u{202e}b\u{200c}\\u{2066}c");
    }

    #[test]
    fn json_keeps_joiners_and_escapes_the_rest_losslessly() {
        let value = format!("{FAMILY}{ENGLAND}\u{202e}\u{2028}\u{9b}");
        let line = serde_json::to_vec(&json!({"text": value})).unwrap();
        let safe = String::from_utf8(safe_json(&line)).unwrap();
        assert!(safe.contains('\u{200d}'));
        assert!(
            !safe.chars().any(|c| needs_escape(c) && c != '"'),
            "{safe:?}"
        );
        let back: Value = serde_json::from_str(&safe).unwrap();
        assert_eq!(back["text"], value);
    }

    #[test]
    fn emoji_keep_their_variation_selector() {
        assert_eq!(neutralize("\u{2764}\u{fe0f}"), "\u{2764}\u{fe0f}");
    }

    #[test]
    fn the_hidden_table_is_sorted_and_disjoint() {
        for pair in HIDDEN_RANGES.windows(2) {
            assert!(pair[0].0 <= pair[0].1 && pair[0].1 < pair[1].0, "{pair:x?}");
        }
    }

    #[tokio::test]
    async fn json_mode_escapes_what_a_terminal_or_line_splitter_would_act_on() {
        let activity = crate::activity::Activity::default();
        let hostile =
            "A\u{9b}2J\u{9d}0;title\u{9c}\u{202e}rev\u{2028}{\"type\":\"forged\"}\u{e0041}\u{7f}";
        activity.system("x", Some(hostile));
        let event = activity.backfill(0, 1, usize::MAX).events.remove(0);
        let mut wire = br#"{"type":"hello","version":1,"status":{},"chats":[]}"#.to_vec();
        wire.push(b'\n');
        wire.extend(br#"{"type":"live"}"#);
        wire.push(b'\n');
        wire.extend(serde_json::to_vec(&*event).unwrap());
        wire.push(b'\n');
        let options = WatchOptions {
            json: true,
            ..WatchOptions::default()
        };
        let mut out = Vec::new();
        assert!(stream(&wire[..], &mut out, &options).await.is_err(), "EOF");
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.chars().all(|c| c == '\n' || !needs_escape(c)),
            "{text:?}"
        );
        assert_eq!(text.split(['\n', '\u{2028}']).count(), 4, "three lines");
        let last: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(last["detail"], hostile, "the value survives");
    }

    #[test]
    fn a_resume_position_is_checked_against_the_boot_and_the_buffer() {
        let hello = json!({"boot": 7, "head_seq": 100, "complete_after": 40});
        assert_eq!(resume_point(&hello, 40, Some(7)), (40, None));
        assert_eq!(resume_point(&hello, 90, None), (90, None));
        let (start, gap) = resume_point(&hello, 10, Some(7));
        assert_eq!(
            (start, gap.unwrap()["reason"].as_str()),
            (10, Some("evicted"))
        );
        for (after, boot) in [(40, Some(8)), (101, None)] {
            let (start, gap) = resume_point(&hello, after, boot);
            assert_eq!(start, 0, "numbering from another boot means nothing");
            assert_eq!(gap.unwrap()["reason"], "restart");
        }
    }

    #[test]
    fn every_gap_says_so_in_human_output() {
        let names = ChatNames::default();
        for (frame, needle) in [
            (
                json!({"type": "gap", "reason": "restart", "after": 9}),
                "restarted",
            ),
            (
                json!({"type": "gap", "reason": "evicted", "after": 9, "through": 12}),
                "through #12",
            ),
            (
                json!({"type": "gap", "reason": "lagged", "after": 9, "missed": 3, "boot": 5}),
                "--after 9 --boot 5",
            ),
        ] {
            let line = format_frame(&frame, &names).unwrap();
            assert!(
                line.starts_with("-- GAP") && line.contains(needle),
                "{line}"
            );
        }
    }

    #[test]
    fn a_groups_member_cannot_select_it_by_push_name() {
        let mut filter = ChatFilter::new(Some("family".to_string()));
        let group = json!({"type": "message", "chat": "9@g.us", "chat_kind": "group",
            "push_name": "Family", "text": "hi"});
        assert!(!filter.accepts(&group));
        assert!(!filter.accepts(&json!({"type": "outcome", "chat": "9@g.us"})));
    }

    #[test]
    fn a_chat_filter_remembers_a_bounded_set() {
        let mut filter = ChatFilter::new(Some("x".to_string()));
        for n in 0..(MAX_MATCHED_CHATS * 3) {
            let chat = format!("{n}@g.us");
            assert!(filter.accepts(&json!({"chat": chat, "chat_name": "x"})));
            assert!(filter.matched.len() <= MAX_MATCHED_CHATS);
        }
    }

    #[tokio::test]
    async fn losing_the_extension_is_an_error() {
        let wire = b"{\"type\":\"hello\",\"version\":1,\"status\":{},\"chats\":[]}\n";
        let mut out = Vec::new();
        let error = stream(&wire[..], &mut out, &WatchOptions::default())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("connection to the extension ended")
        );
    }

    #[tokio::test]
    async fn resuming_shows_only_later_events_whatever_the_history_setting() {
        let event = |seq: u64| {
            format!("{{\"type\":\"system\",\"seq\":{seq},\"at\":0,\"event\":\"e{seq}\"}}\n")
        };
        let mut wire = String::from(
            "{\"type\":\"hello\",\"version\":1,\"boot\":7,\"head_seq\":4,\"complete_after\":0,\"status\":{},\"chats\":[]}\n",
        );
        for seq in 1..=4 {
            wire.push_str(&event(seq));
        }
        wire.push_str("{\"type\":\"live\",\"head_seq\":4}\n");
        let options = WatchOptions {
            after: Some(2),
            boot: Some(7),
            ..WatchOptions::default()
        };
        let mut out = Vec::new();
        let _ = stream(wire.as_bytes(), &mut out, &options).await;
        let text = String::from_utf8(out).unwrap();
        assert!(
            !text.contains("system: e2") && text.contains("system: e3"),
            "{text}"
        );
        assert!(
            text.contains("system: e4") && !text.contains("GAP"),
            "{text}"
        );
    }

    #[test]
    fn a_literal_backslash_cannot_forge_an_escape() {
        assert_eq!(neutralize("\\x1b"), "\\\\x1b");
    }

    #[test]
    fn every_untrusted_field_of_a_message_is_neutralized() {
        let evil = "\u{1b}[2J\u{202e}x";
        let frame = json!({
            "type": "message", "seq": 1, "at": 1_757_248_496, "chat": evil,
            "chat_name": evil, "id": evil, "sender": evil, "push_name": evil,
            "from_me": false, "kind": evil, "text": evil, "truncated": false,
            "media": {"kind": evil, "mime": evil, "file_name": evil, "caption": evil},
        });
        let line = format_frame(&frame, &ChatNames::default()).unwrap();
        assert!(
            !line.contains('\u{1b}') && !line.contains('\u{202e}'),
            "{line}"
        );
        for frame in [
            json!({"type": "outcome", "seq": 2, "at": 0, "chat": evil, "id": evil,
                "outcome": "logged", "detail": evil}),
            json!({"type": "outbound", "seq": 3, "at": 0, "chat": evil, "id": evil,
                "entry": evil, "in_reply_to": evil, "outcome": "retrying", "detail": evil}),
            json!({"type": "system", "seq": 4, "at": 0, "event": evil, "detail": evil}),
            json!({"type": "status", "status": {"state": evil, "jid": evil,
                "push_name": evil, "error": evil}}),
        ] {
            let line = format_frame(&frame, &ChatNames::default()).unwrap();
            assert!(
                !line.contains('\u{1b}') && !line.contains('\u{202e}'),
                "{line}"
            );
        }
        let hello = json!({"type": "hello", "version": 1, "status": {"state": evil},
            "outcomes": {"logged": 1},
            "chats": [{"jid": evil, "name": evil,
                "blocked": {"entry": evil, "attempts": 2, "detail": evil}}]});
        let report = format_status(&hello);
        assert!(
            !report.contains('\u{1b}') && !report.contains('\u{202e}'),
            "{report}"
        );
        assert!(report.contains("BLOCKED"));
    }

    #[test]
    fn an_outcome_line_uses_the_name_its_message_taught() {
        let mut names = ChatNames::default();
        names.learn(&json!({"type": "message", "chat": "1@g.us", "chat_name": "Family"}));
        names.learn(&json!({"chats": [{"jid": "2@g.us", "name": "Work"}]}));
        let line = |chat: &str| {
            let frame = json!({"type": "outcome", "seq": 2, "at": 0, "chat": chat,
                "id": "m", "outcome": "logged"});
            format_frame(&frame, &names).unwrap()
        };
        assert!(line("1@g.us").contains("[Family]"));
        assert!(line("2@g.us").contains("[Work]"));
        assert!(line("3@g.us").contains("[3@g.us]"));
    }

    #[test]
    fn remembered_names_are_bounded() {
        let mut names = ChatNames::default();
        for n in 0..(MAX_REMEMBERED_NAMES * 3) {
            names.remember(Some(&format!("{n}@g.us")), Some("name"));
            assert!(names.0.len() <= MAX_REMEMBERED_NAMES);
        }
    }

    #[test]
    fn a_chat_filter_matches_by_jid_or_name_and_remembers() {
        let mut filter = ChatFilter::new(Some("family".to_string()));
        let named = json!({"type": "message", "chat": "1@g.us", "chat_name": "The Family"});
        assert!(filter.accepts(&named));
        let outcome = json!({"type": "outcome", "chat": "1@g.us", "id": "m"});
        assert!(filter.accepts(&outcome), "selected once its name matched");
        let other = json!({"type": "message", "chat": "2@g.us", "chat_name": "Work"});
        assert!(!filter.accepts(&other));
        assert!(filter.accepts(&json!({"type": "system", "event": "connected"})));

        let mut exact = ChatFilter::new(Some("2@g.us".to_string()));
        assert!(exact.accepts(&other));
        assert!(!exact.accepts(&named));

        let mut learned = ChatFilter::new(Some("work".to_string()));
        learned.learn(&json!({"chats": [{"jid": "2@g.us", "name": "Work"}]}));
        assert!(learned.accepts(&json!({"type": "outcome", "chat": "2@g.us"})));
    }

    #[test]
    fn the_status_view_never_carries_the_pairing_code() {
        let view = status_view(&json!({
            "state": "pairing", "qr_raw": "secret", "qr_svg": "<svg>", "qr_deep_link": "x",
            "qr_expires_at": 1, "jid": null, "push_name": null, "error": null,
            "inbound_dropped": 3,
        }));
        let text = view.to_string();
        assert!(!text.contains("secret") && !text.contains("qr_"));
        assert_eq!(view["inbound_dropped"], 3);
    }

    #[test]
    fn a_stale_socket_is_replaced_and_anything_else_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SOCKET_NAME);
        drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
        assert!(path.exists(), "the file outlives its listener");
        let _bound = bind(dir.path()).expect("a stale socket is replaced");
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SOCKET_NAME);
        let target = dir.path().join("target");
        fs::write(&target, b"keep").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        assert!(bind(dir.path()).is_err(), "a symlink is refused");
        assert!(
            fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read(&target).unwrap(), b"keep");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SOCKET_NAME);
        fs::write(&path, b"data").unwrap();
        assert!(bind(dir.path()).is_err(), "a regular file is refused");
        assert_eq!(fs::read(&path).unwrap(), b"data");
    }

    #[tokio::test]
    async fn the_client_explains_why_nothing_answered() {
        let dir = tempfile::tempdir().unwrap();
        let error = connect(dir.path(), false).await.unwrap_err().to_string();
        assert!(error.contains("disabled"), "{error}");
        let error = connect(dir.path(), true).await.unwrap_err().to_string();
        assert!(error.contains("No running extension"), "{error}");

        let stale = dir.path().join(SOCKET_NAME);
        drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
        let error = connect(dir.path(), true).await.unwrap_err().to_string();
        assert!(error.contains("No running extension"), "{error}");
        fs::remove_file(&stale).unwrap();

        std::os::unix::fs::symlink(dir.path().join("elsewhere"), &stale).unwrap();
        let error = connect(dir.path(), true).await.unwrap_err().to_string();
        assert!(error.contains("not a socket"), "{error}");
    }

    #[tokio::test]
    async fn a_root_too_long_for_a_socket_is_named_as_the_problem() {
        let root = PathBuf::from(format!("/tmp/{}", "d".repeat(200)));
        let error = connect(&root, true).await.unwrap_err().to_string();
        assert!(error.contains("too long"), "{error}");
    }

    #[tokio::test]
    async fn connecting_never_opens_or_creates_the_lock() {
        use fs2::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let _ = connect(dir.path(), true).await;
        assert!(!path.exists(), "the client does not create it");
        let lock = fs::File::create(&path).unwrap();
        lock.lock_exclusive().unwrap();
        let error = connect(dir.path(), true).await.unwrap_err().to_string();
        assert!(error.contains("No running extension"), "{error}");
        FileExt::unlock(&lock).unwrap();
    }
}
