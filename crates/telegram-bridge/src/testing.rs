//! A fake Bot API server on loopback and a fake host.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use bridge_core::host::{
    ConversationView, EntryView, Host, QuestionStatus, QuestionView, Resolved, SendRequest,
};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::api::{ApiClient, ApiConfig, BotToken, PollConfig};
use crate::bot::{BotConfig, Clock, Shared};

pub(crate) const TOKEN: &str = "123456:TEST-secret_part";
pub(crate) const OWNER: &str = "owner:ws";
pub(crate) const CONV: &str = "conv1";
pub(crate) const NOW: i64 = 1_800_000_000;

pub(crate) fn config(base_url: &str) -> BotConfig {
    BotConfig {
        enabled: true,
        api: ApiConfig {
            base_url: base_url.to_string(),
            connect_timeout: Duration::from_secs(2),
            call_timeout: Duration::from_secs(20),
        },
        poll: PollConfig {
            wait: Duration::from_secs(1),
            retry_min: Duration::from_millis(10),
            retry_max: Duration::from_millis(50),
        },
        ..BotConfig::default()
    }
}

/// A clock the test sets.
#[derive(Clone)]
pub(crate) struct TestClock(Arc<AtomicI64>);

impl TestClock {
    pub(crate) fn new() -> Self {
        TestClock(Arc::new(AtomicI64::new(NOW)))
    }

    pub(crate) fn advance(&self, secs: i64) {
        self.0.fetch_add(secs, Ordering::SeqCst);
    }

    pub(crate) fn clock(&self) -> Clock {
        let now = self.0.clone();
        Arc::new(move || now.load(Ordering::SeqCst))
    }
}

pub(crate) fn shared(root: &Path) -> Arc<Shared> {
    let host = Arc::new(FakeHost::default());
    let shared = Shared::new(root, config(""), host, TestClock::new().clock());
    Arc::new(shared.unwrap())
}

#[derive(Default)]
struct FakeState {
    updates: Vec<Value>,
    calls: Vec<(String, Value)>,
    /// Answers to give before the usual ones, by method.
    scripted: HashMap<String, VecDeque<(u16, Value)>>,
    next_message_id: i64,
    /// The time messages are sent at.
    date: i64,
    /// Methods that never answer.
    hanging: Vec<String>,
    bot_id: i64,
}

/// A Bot API that keeps updates until they are confirmed, as the real one.
#[derive(Clone)]
pub(crate) struct Fake {
    pub base_url: String,
    state: Arc<Mutex<FakeState>>,
}

impl Fake {
    pub(crate) fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let fake = Fake {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            state: Arc::new(Mutex::new(FakeState {
                next_message_id: 5000,
                date: NOW - 10,
                bot_id: 123_456,
                ..FakeState::default()
            })),
        };
        let server = fake.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let server = server.clone();
                std::thread::spawn(move || server.serve(stream));
            }
        });
        fake
    }

    pub(crate) fn client(&self) -> ApiClient {
        let token = BotToken::parse(TOKEN).unwrap();
        ApiClient::new(token, config(&self.base_url).api)
    }

    pub(crate) fn push(&self, update: Value) {
        self.state.lock().unwrap().updates.push(update);
    }

    pub(crate) fn fail(&self, method: &str, code: u16, description: &str, parameters: Value) {
        let body = json!({
            "ok": false,
            "error_code": code,
            "description": description,
            "parameters": parameters,
        });
        self.script(method, code, body);
    }

    pub(crate) fn raw(&self, method: &str, body: Value) {
        self.script(method, 200, body);
    }

    fn script(&self, method: &str, code: u16, body: Value) {
        let mut state = self.state.lock().unwrap();
        let queue = state.scripted.entry(method.to_string()).or_default();
        queue.push_back((code, body));
    }

    pub(crate) fn hang(&self, method: &str) {
        self.state.lock().unwrap().hanging.push(method.to_string());
    }

    pub(crate) fn send_at(&self, date: i64) {
        self.state.lock().unwrap().date = date;
    }

    pub(crate) fn become_bot(&self, bot_id: i64) {
        self.state.lock().unwrap().bot_id = bot_id;
    }

    pub(crate) fn unconfirmed(&self) -> usize {
        self.state.lock().unwrap().updates.len()
    }

    /// The parameters of every call of a method so far.
    pub(crate) fn calls(&self, method: &str) -> Vec<Value> {
        let state = self.state.lock().unwrap();
        let calls = state.calls.iter().filter(|(name, _)| name == method);
        calls.map(|(_, params)| params.clone()).collect()
    }

    fn serve(&self, mut stream: TcpStream) {
        let Some((path, params)) = read_request(&mut stream) else {
            return;
        };
        let method = path.rsplit('/').next().unwrap().to_string();
        let (hangs, scripted) = {
            let mut state = self.state.lock().unwrap();
            state.calls.push((method.clone(), params.clone()));
            let scripted = state
                .scripted
                .get_mut(&method)
                .and_then(VecDeque::pop_front);
            (state.hanging.contains(&method), scripted)
        };
        if hangs {
            std::thread::sleep(Duration::from_secs(60));
            return;
        }
        let (code, body) = scripted.unwrap_or_else(|| {
            let result = self.answer(&method, &params);
            (200, json!({ "ok": true, "result": result }))
        });
        let body = body.to_string();
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 {code} X\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    }

    fn answer(&self, method: &str, params: &Value) -> Value {
        let mut state = self.state.lock().unwrap();
        match method {
            "getMe" => json!({
                "id": state.bot_id,
                "is_bot": true,
                "first_name": "Bridge",
                "username": "BridgeBot",
            }),
            "getUpdates" => {
                if let Some(offset) = params["offset"].as_i64() {
                    let kept = |update: &Value| update["update_id"].as_i64() >= Some(offset);
                    state.updates.retain(kept);
                }
                if state.updates.is_empty() {
                    drop(state);
                    std::thread::sleep(Duration::from_millis(5));
                    return json!([]);
                }
                json!(state.updates)
            }
            "sendMessage" => {
                state.next_message_id += 1;
                json!({ "message_id": state.next_message_id, "date": state.date })
            }
            _ => json!(true),
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Option<(String, Value)> {
    let mut data = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        if let Some(end) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&data[..end]);
            let length: usize = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))?
                .1
                .trim()
                .parse()
                .ok()?;
            let body = &data[end + 4..];
            if body.len() >= length {
                let path = head.split(' ').nth(1)?.to_string();
                return Some((path, serde_json::from_slice(body).ok()?));
            }
        }
        let read = stream.read(&mut buffer).ok()?;
        if read == 0 {
            return None;
        }
        data.extend_from_slice(&buffer[..read]);
    }
}

/// Conversations by id, all under [`OWNER`]. It settles questions the way the
/// real host does.
pub(crate) struct FakeHost {
    conversations: Mutex<HashMap<String, Resolved>>,
    sent: Mutex<Vec<(String, SendRequest)>>,
    updates: broadcast::Sender<()>,
    /// Set to stop the next `resolve`, to change things between a check and
    /// its use.
    on_resolve: Mutex<Option<Arc<tokio::sync::Notify>>>,
    resume: tokio::sync::Notify,
    panics: AtomicBool,
}

impl Default for FakeHost {
    fn default() -> Self {
        FakeHost {
            conversations: Mutex::default(),
            sent: Mutex::default(),
            updates: broadcast::channel(16).0,
            on_resolve: Mutex::default(),
            resume: tokio::sync::Notify::new(),
            panics: AtomicBool::new(false),
        }
    }
}

impl FakeHost {
    pub(crate) fn set(&self, conversation: &str, entries: Vec<EntryView>) {
        let view = ConversationView {
            title: "Fix the build".into(),
            phase: "Running".into(),
            entries,
            ..ConversationView::default()
        };
        self.set_resolved(conversation, Resolved::Found(view));
    }

    pub(crate) fn set_resolved(&self, conversation: &str, resolved: Resolved) {
        let mut conversations = self.conversations.lock().unwrap();
        conversations.insert(conversation.to_string(), resolved);
        drop(conversations);
        let _ = self.updates.send(());
    }

    pub(crate) fn sent(&self) -> Vec<(String, SendRequest)> {
        self.sent.lock().unwrap().clone()
    }

    /// Stop the next `resolve` until [`release`](Self::release); the returned
    /// handle fires once it got there.
    pub(crate) fn hold_resolve(&self) -> Arc<tokio::sync::Notify> {
        let reached = Arc::new(tokio::sync::Notify::new());
        *self.on_resolve.lock().unwrap() = Some(reached.clone());
        reached
    }

    /// Make the next `resolve` panic.
    pub(crate) fn panic_next(&self) {
        self.panics.store(true, Ordering::SeqCst);
    }

    pub(crate) fn release(&self) {
        self.resume.notify_one();
    }
}

impl Host for FakeHost {
    fn resolve<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
    ) -> Pin<Box<dyn Future<Output = Resolved> + Send + 'a>> {
        Box::pin(async move {
            assert!(!self.panics.swap(false, Ordering::SeqCst), "asked to");
            if owner != OWNER {
                return Resolved::NotLoaded;
            }
            let resolved = self
                .conversations
                .lock()
                .unwrap()
                .get(conversation)
                .cloned();
            let held = self.on_resolve.lock().unwrap().take();
            if let Some(reached) = held {
                reached.notify_one();
                self.resume.notified().await;
            }
            resolved.unwrap_or(Resolved::Missing)
        })
    }

    fn send<'a>(
        &'a self,
        _owner: &'a str,
        conversation: &'a str,
        send: SendRequest,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let mut conversations = self.conversations.lock().unwrap();
            let Some(Resolved::Found(view)) = conversations.get_mut(conversation) else {
                bail!("No agent is running for this conversation.");
            };
            if let Some(id) = &send.question {
                let question = view
                    .entries
                    .iter_mut()
                    .find(|entry| entry.id == *id)
                    .and_then(|entry| entry.question.as_mut());
                match question {
                    Some(question) if question.status == QuestionStatus::Pending => {
                        question.status = QuestionStatus::Answered;
                    }
                    _ => bail!("Refused by the host."),
                }
            }
            let mut sent = self.sent.lock().unwrap();
            sent.push((conversation.to_string(), send));
            Ok(())
        })
    }

    fn subscribe<'a>(
        &'a self,
        _owner: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>> {
        Box::pin(async move { Some(self.updates.subscribe()) })
    }
}

pub(crate) fn options(options: &[&str]) -> Vec<String> {
    options.iter().map(|option| option.to_string()).collect()
}

pub(crate) fn entry(id: &str, kind: &str, body: &str) -> EntryView {
    EntryView {
        id: id.to_string(),
        kind: kind.to_string(),
        body: body.to_string(),
        role: "assistant".to_string(),
        agent_name: "claude".to_string(),
        question: None,
    }
}

/// A pending question.
pub(crate) fn question(id: &str, shown: &[&str]) -> EntryView {
    EntryView {
        question: Some(QuestionView {
            options: options(shown),
            status: QuestionStatus::Pending,
        }),
        ..entry(id, "question", "Where?")
    }
}
