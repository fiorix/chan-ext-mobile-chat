//! The real watch socket server and the real client, over a real Unix socket,
//! against events injected into the activity record.
#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::watch as tokio_watch;
use whatsapp_bridge::activity::{Activity, Outcome};
use whatsapp_bridge::client::{ChatId, Inbound, InboundKind};
use whatsapp_bridge::watch::{self, WatchOptions, WatchServer};
use whatsapp_bridge::{Bridge, BridgeConfig};

const DM: &str = "447700900123@s.whatsapp.net";
const GROUP: &str = "120363000000000001@g.us";

fn config() -> BridgeConfig {
    BridgeConfig {
        log_max_bytes: 1024 * 1024,
        log_keep: 10,
        media_max_bytes: 1024,
        media: Vec::new(),
        reply_progress: true,
        command_max_age_secs: 300,
    }
}

fn inbound(chat: &str, id: &str, text: &str) -> Inbound {
    Inbound {
        id: id.to_string(),
        chat: ChatId(chat.to_string()),
        sender: DM.to_string(),
        sender_alt: None,
        push_name: "Alex".to_string(),
        timestamp: "2026-09-07T12:34:56Z".to_string(),
        timestamp_unix: 1_757_248_496,
        from_me: false,
        is_group: chat.ends_with("@g.us"),
        kind: InboundKind::Text,
        text: text.to_string(),
        media: None,
        quoted_id: None,
        activity_seq: None,
        is_offline: false,
    }
}

struct Served {
    _dir: tempfile::TempDir,
    root: std::path::PathBuf,
    activity: Arc<Activity>,
    status: tokio_watch::Sender<Value>,
    _bridge: Bridge,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn serve(tune: impl FnOnce(WatchServer) -> WatchServer) -> Served {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wa");
    let bridge = Bridge::new(true, config(), &root).unwrap();
    let activity = Arc::new(Activity::default());
    let (status, status_rx) = tokio_watch::channel(json!({
        "state": "connected",
        "jid": DM,
        "push_name": "Alex",
        "error": null,
        "inbound_dropped": 4,
        "qr_raw": "pairing-secret",
    }));
    let listener = bridge.bind_watch().unwrap();
    let server = tune(WatchServer::new(activity.clone(), status_rx));
    let server = tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    Served {
        _dir: dir,
        root,
        activity,
        status,
        _bridge: bridge,
        server,
    }
}

/// A raw session reading frames.
struct Raw(BufReader<UnixStream>);

impl Raw {
    async fn connect(served: &Served) -> Self {
        Raw(BufReader::new(
            watch::connect(&served.root, true).await.unwrap(),
        ))
    }

    async fn next(&mut self) -> Option<Value> {
        let mut line = String::new();
        let read = tokio::time::timeout(Duration::from_secs(5), self.0.read_line(&mut line))
            .await
            .expect("a frame within the timeout");
        match read {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(serde_json::from_str(&line).unwrap()),
        }
    }

    /// Frames up to and including `live`.
    async fn until_live(&mut self) -> Vec<Value> {
        let mut frames = Vec::new();
        while let Some(frame) = self.next().await {
            let done = frame["type"] == "live";
            frames.push(frame);
            if done {
                return frames;
            }
        }
        panic!("the session ended before going live: {frames:?}");
    }

    async fn next_of(&mut self, kind: &str) -> Value {
        loop {
            let frame = self.next().await.expect("the session is open");
            if frame["type"] == kind {
                return frame;
            }
        }
    }
}

/// The read half of a session whose write half is in use.
struct Raw2(BufReader<tokio::net::unix::OwnedReadHalf>);

impl Raw2 {
    async fn next(&mut self) -> Option<Value> {
        let mut line = String::new();
        let read = tokio::time::timeout(Duration::from_secs(5), self.0.read_line(&mut line))
            .await
            .expect("a frame within the timeout");
        match read {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(serde_json::from_str(&line).unwrap()),
        }
    }

    async fn until_live(&mut self) {
        while let Some(frame) = self.next().await {
            if frame["type"] == "live" {
                return;
            }
        }
        panic!("the session ended before going live");
    }
}

/// Run the real client over a real socket until its output holds `want`.
async fn client_output(served: &Served, options: WatchOptions, want: &str) -> String {
    let stream = watch::connect(&served.root, true).await.unwrap();
    let (out, mut reader) = tokio::io::duplex(1 << 20);
    let client = tokio::spawn(async move {
        let mut out = out;
        watch::stream(stream, &mut out, &options).await
    });
    let mut text = String::new();
    let mut lines = BufReader::new(&mut reader);
    while !text.contains(want) {
        let mut line = String::new();
        let read = tokio::time::timeout(Duration::from_secs(5), lines.read_line(&mut line))
            .await
            .unwrap_or_else(|_| panic!("{want:?} not in output: {text}"))
            .unwrap();
        assert_ne!(read, 0, "output ended without {want:?}: {text}");
        text.push_str(&line);
    }
    client.abort();
    text
}

#[tokio::test]
async fn a_session_is_hello_then_history_then_live_events() {
    let served = serve(|server| server);
    served.activity.system("connected", None);
    served.activity.message(&inbound(GROUP, "m1", "before"));
    served
        .activity
        .outcome(GROUP, "m1", None, Outcome::Ignored, None);

    let mut session = Raw::connect(&served).await;
    let frames = session.until_live().await;
    assert_eq!(frames[0]["type"], "hello");
    assert_eq!(frames[0]["version"], watch::PROTOCOL_VERSION);
    assert_eq!(frames[0]["status"]["state"], "connected");
    assert_eq!(frames[0]["status"]["inbound_dropped"], 4);
    assert_eq!(frames[0]["head_seq"], 3);
    assert_eq!(frames[0]["chats"][0]["jid"], GROUP);
    let seqs: Vec<u64> = frames[1..frames.len() - 1]
        .iter()
        .map(|frame| frame["seq"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs, [1, 2, 3]);
    assert!(
        !frames
            .iter()
            .any(|frame| frame.to_string().contains("pairing-secret")),
        "the pairing code never reaches a watcher"
    );

    served.activity.message(&inbound(GROUP, "m2", "after"));
    let live = session.next_of("message").await;
    assert_eq!(
        (live["seq"].as_u64(), live["text"].as_str()),
        (Some(4), Some("after"))
    );

    served
        .status
        .send_modify(|status| status["state"] = json!("reconnecting"));
    let status = session.next_of("status").await;
    assert_eq!(status["status"]["state"], "reconnecting");
    assert!(status["status"].get("qr_raw").is_none());
}

#[tokio::test]
async fn a_client_write_changes_nothing() {
    let served = serve(|server| server);
    served.activity.message(&inbound(DM, "m1", "one"));
    let before = served.activity.overview();
    let settings = served.root.join("settings.json");

    let mut stream = watch::connect(&served.root, true).await.unwrap();
    for payload in [
        b"{\"op\":\"whatsapp_set_chat\",\"jid\":\"x\",\"record\":true}\n".as_slice(),
        b"{\"type\":\"subscribe\"}\n",
        b"\x00\xff garbage\n",
    ] {
        stream.write_all(payload).await.unwrap();
    }
    let mut session = Raw(BufReader::new(stream));
    let frames = session.until_live().await;
    assert_eq!(frames[0]["type"], "hello", "the session is unaffected");
    assert_eq!(served.activity.overview(), before);
    assert!(!settings.exists(), "nothing reached the settings");

    served.activity.message(&inbound(DM, "m2", "two"));
    assert_eq!(session.next_of("message").await["id"], "m2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flood_of_client_data_is_discarded() {
    let served = serve(|server| server);
    let stream = watch::connect(&served.root, true).await.unwrap();
    let (reader, mut writer) = stream.into_split();
    let mut session = Raw2(BufReader::new(reader));
    session.until_live().await;
    let junk = vec![b'x'; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..64 {
            writer.write_all(&junk).await.unwrap();
        }
    })
    .await
    .expect("the server keeps draining");
    served.activity.message(&inbound(DM, "after", "still live"));
    loop {
        let frame = session.next().await.expect("the session is open");
        if frame["id"] == "after" {
            break;
        }
    }
    assert_eq!(served.activity.overview().messages, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_client_is_dropped_and_stalls_nothing() {
    let served = serve(|server| server.with_write_timeout(Duration::from_millis(100)));
    let mut fast = Raw::connect(&served).await;
    fast.until_live().await;

    // Connected, and never reads.
    let slow = watch::connect(&served.root, true).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The fast client drains on its own task until it sees the last message.
    let drained = tokio::spawn(async move {
        while let Some(frame) = fast.next().await {
            if frame["id"] == "last" {
                return true;
            }
        }
        false
    });
    let body = "x".repeat(4000);
    let started = std::time::Instant::now();
    for n in 0..4000 {
        let chat = format!("1203630000{:05}@g.us", n % 50);
        served.activity.message(&inbound(&chat, "m", &body));
        if n % 32 == 0 {
            tokio::task::yield_now().await;
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "recording kept pace: {:?}",
        started.elapsed()
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    served.activity.message(&inbound(DM, "last", "end"));
    assert!(drained.await.unwrap(), "the fast client kept receiving");

    // Once its buffer is full the server gives up on the slow client.
    let readable = async {
        let mut reader = BufReader::new(slow);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), readable)
        .await
        .expect("the slow client was disconnected");

    served
        .activity
        .message(&inbound(DM, "after", "still flowing"));
    let mut late = Raw::connect(&served).await;
    let frames = late.until_live().await;
    assert!(frames.iter().any(|frame| frame["id"] == "after"));
}

#[tokio::test]
async fn clients_past_the_cap_are_told_and_closed() {
    let served = serve(|server| server.with_max_clients(1));
    let mut first = Raw::connect(&served).await;
    first.until_live().await;

    let stream = watch::connect(&served.root, true).await.unwrap();
    let (mut out, _reader) = tokio::io::duplex(1024);
    let error = watch::stream(stream, &mut out, &WatchOptions::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Too many watchers"), "{error}");

    drop(first);
    // The slot frees once the server notices, at its next write.
    served.activity.system("tick", None);
    tokio::time::sleep(Duration::from_millis(50)).await;
    served.activity.system("tick", None);
    let mut third = None;
    for _ in 0..50 {
        let mut session = Raw::connect(&served).await;
        if session
            .next()
            .await
            .is_some_and(|frame| frame["type"] == "hello")
        {
            third = Some(session);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(third.is_some(), "the slot came back");
}

#[tokio::test]
async fn a_closed_idle_client_frees_its_slot_at_the_heartbeat() {
    let served = serve(|server| {
        server
            .with_max_clients(1)
            .with_heartbeat(Duration::from_millis(30))
    });
    let mut first = Raw::connect(&served).await;
    first.until_live().await;
    first.next_of("heartbeat").await;
    drop(first);
    let mut slot_free = false;
    for _ in 0..100 {
        let mut session = Raw::connect(&served).await;
        if session
            .next()
            .await
            .is_some_and(|frame| frame["type"] == "hello")
        {
            slot_free = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(slot_free);
}

#[tokio::test]
async fn the_cli_prints_history_then_follows_with_hostile_text_neutralized() {
    let served = serve(|server| server);
    for n in 0..5 {
        served
            .activity
            .message(&inbound(DM, &format!("old-{n}"), &format!("history {n}")));
    }
    let hostile = "evil\u{1b}]0;pwned\u{7}\u{1b}[2J\u{202e}txt";
    let mut message = inbound(GROUP, "hostile", hostile);
    message.push_name = format!("Mallory{hostile}");
    served.activity.message(&message);
    served
        .activity
        .outcome(GROUP, "hostile", None, Outcome::SenderDenied, None);

    let output = client_output(
        &served,
        WatchOptions {
            history: 3,
            ..WatchOptions::default()
        },
        "-> sender_denied",
    )
    .await;
    assert!(output.contains("state: connected"), "{output}");
    assert!(
        !output.contains("history 2"),
        "only the last 3 events: {output}"
    );
    assert!(output.contains("history 3") || output.contains("history 4"));
    assert!(output.contains("\\x1b]0;pwned\\x07"), "{output}");
    assert!(!output.contains('\u{1b}') && !output.contains('\u{202e}'));
}

#[tokio::test]
async fn the_cli_json_mode_passes_frames_through() {
    let served = serve(|server| server);
    let hostile = "raw\u{1b}[31m";
    served.activity.message(&inbound(DM, "m1", hostile));
    let output = client_output(
        &served,
        WatchOptions {
            json: true,
            history: 10,
            ..WatchOptions::default()
        },
        "\"type\":\"live\"",
    )
    .await;
    let frames: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).expect("every line is JSON"))
        .collect();
    assert_eq!(frames[0]["type"], "hello");
    assert_eq!(frames[1]["text"], hostile, "JSON keeps the original text");
}

#[tokio::test]
async fn the_cli_chat_filter_selects_one_chat_and_keeps_system_events() {
    let served = serve(|server| server);
    served
        .activity
        .set_group_names([(GROUP.to_string(), "Family".to_string())]);
    served
        .activity
        .message(&inbound(DM, "dm-1", "not this one"));
    served
        .activity
        .message(&inbound(GROUP, "group-1", "this one"));
    served.activity.system("connected", None);
    served
        .activity
        .outcome(GROUP, "group-1", None, Outcome::Ignored, None);
    let output = client_output(
        &served,
        WatchOptions {
            chat: Some("family".to_string()),
            history: 10,
            ..WatchOptions::default()
        },
        "-- live --",
    )
    .await;
    assert!(output.contains("this one"), "{output}");
    assert!(!output.contains("not this one"), "{output}");
    assert!(output.contains("system: connected"), "{output}");
    assert!(output.contains("group-1 -> ignored"), "{output}");
}

#[tokio::test]
async fn the_status_command_reports_and_returns() {
    let served = serve(|server| server);
    served.activity.message(&inbound(DM, "m1", "one"));
    served
        .activity
        .outcome(DM, "m1", None, Outcome::Logged, None);
    let stream = watch::connect(&served.root, true).await.unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        watch::status(stream, &mut out, false),
    )
    .await
    .expect("status returns on its own")
    .unwrap();
    let text = String::from_utf8(out).unwrap();
    assert!(text.contains("state: connected"), "{text}");
    assert!(text.contains("dropped: 4"), "{text}");
    assert!(text.contains("logged=1"), "{text}");
}

#[tokio::test]
async fn a_closed_output_ends_the_watch_cleanly() {
    let served = serve(|server| server);
    served.activity.message(&inbound(DM, "m1", "one"));
    let stream = watch::connect(&served.root, true).await.unwrap();
    let (mut out, reader) = tokio::io::duplex(16);
    drop(reader);
    let options = WatchOptions {
        history: 10,
        ..WatchOptions::default()
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        watch::stream(stream, &mut out, &options),
    )
    .await
    .expect("the client stops")
    .expect("a reader going away is a clean end");
}

#[tokio::test]
async fn losing_the_server_is_reported_as_an_error() {
    let (client_end, server_end) = UnixStream::pair().unwrap();
    drop(server_end);
    let mut out = Vec::new();
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        watch::stream(client_end, &mut out, &WatchOptions::default()),
    )
    .await
    .expect("the client stops")
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("connection to the extension ended")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watcher_dropped_as_a_slow_reader_says_so() {
    let served = serve(|server| server.with_write_timeout(Duration::from_millis(100)));
    let stream = watch::connect(&served.root, true).await.unwrap();
    // The output stalls, so the client stops reading the socket too.
    let (mut out, reader) = tokio::io::duplex(64);
    let options = WatchOptions {
        history: 1,
        ..WatchOptions::default()
    };
    let client = tokio::spawn(async move {
        let result = watch::stream(stream, &mut out, &options).await;
        drop(out);
        result
    });
    let body = "x".repeat(4000);
    for n in 0..2000 {
        served.activity.message(&inbound(
            &format!("1203630000{:05}@g.us", n % 50),
            "m",
            &body,
        ));
        if n % 64 == 0 {
            tokio::task::yield_now().await;
        }
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    // Reading the backlog lets the client reach the end of the dropped session.
    let drain = tokio::spawn(async move {
        let mut reader = BufReader::new(reader);
        let mut line = String::new();
        while reader.read_line(&mut line).await.is_ok_and(|read| read > 0) {
            line.clear();
        }
    });
    let result = tokio::time::timeout(Duration::from_secs(20), client)
        .await
        .expect("the client ends")
        .unwrap();
    drain.abort();
    let error = result.expect_err("being dropped is not a clean exit");
    assert!(error.to_string().contains("fell too far behind"), "{error}");
}

#[tokio::test]
async fn finished_status_commands_free_their_slots() {
    let served = serve(|server| server);
    for _ in 0..(watch::MAX_CLIENTS * 2) {
        let stream = watch::connect(&served.root, true).await.unwrap();
        let mut out = Vec::new();
        watch::status(stream, &mut out, false).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let stream = watch::connect(&served.root, true).await.unwrap();
    let mut out = Vec::new();
    watch::status(stream, &mut out, false)
        .await
        .expect("slots were released as each command exited");
}

#[tokio::test]
async fn a_stale_socket_file_from_a_dead_process_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wa");
    std::fs::create_dir(&root).unwrap();
    let path = watch::socket_path(&root);
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    let error = watch::connect(&root, true).await.unwrap_err().to_string();
    assert!(error.contains("No running extension"), "{error}");

    let bridge = Bridge::new(true, config(), &root).unwrap();
    let listener = bridge.bind_watch().expect("the stale file is replaced");
    let activity = Arc::new(Activity::default());
    activity.message(&inbound(DM, "m1", "fresh"));
    let (_status, status_rx) = tokio_watch::channel(json!({"state": "connected"}));
    let server = tokio::spawn(WatchServer::new(activity, status_rx).serve(listener));
    let stream = watch::connect(&root, true).await.unwrap();
    let mut session = Raw(BufReader::new(stream));
    let frames = session.until_live().await;
    assert!(frames.iter().any(|frame| frame["text"] == "fresh"));
    server.abort();
}

#[tokio::test]
async fn the_socket_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let served = serve(|server| server);
    let path = watch::socket_path(&served.root);
    let socket = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    let root = std::fs::metadata(&served.root)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!((socket, root), (0o600, 0o700));
}
