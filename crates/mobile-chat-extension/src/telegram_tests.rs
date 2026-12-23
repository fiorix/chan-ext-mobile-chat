use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;

use futures_util::{SinkExt, StreamExt};
use telegram_bridge::api::{ApiConfig, BotToken, PollConfig};
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

use super::*;
use crate::host::testing::{Fixture, fixture};
use crate::{BrowserContext, ClientRequest};

const TOKEN: &str = "123456:TEST-secret_part";
const BOT_ID: i64 = 123_456;
const GROUP: i64 = -1001;

/// A Bot API on loopback that hands out each pushed update once.
#[derive(Clone)]
struct FakeApi {
    url: String,
    updates: Arc<Mutex<Vec<Value>>>,
}

impl FakeApi {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let api = FakeApi {
            url: format!("http://{}", listener.local_addr().unwrap()),
            updates: Arc::default(),
        };
        let server = api.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let server = server.clone();
                std::thread::spawn(move || server.serve(stream));
            }
        });
        api
    }

    fn serve(&self, mut stream: TcpStream) {
        let mut data = Vec::new();
        let mut buffer = [0; 4096];
        // Requests are small JSON documents, complete once they parse.
        let path = loop {
            let read = stream.read(&mut buffer).unwrap_or(0);
            if read == 0 {
                return;
            }
            data.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&data);
            if let Some((head, body)) = text.split_once("\r\n\r\n")
                && serde_json::from_str::<Value>(body).is_ok()
            {
                break head.split(' ').nth(1).unwrap().to_string();
            }
        };
        let result = match path.rsplit('/').next().unwrap() {
            "getMe" => json!({
                "id": BOT_ID, "is_bot": true, "first_name": "B", "username": "BridgeBot",
            }),
            "getUpdates" => {
                std::thread::sleep(Duration::from_millis(5));
                json!(std::mem::take(&mut *self.updates.lock().unwrap()))
            }
            "sendMessage" => json!({"message_id": 1}),
            _ => json!(true),
        };
        let body = json!({"ok": true, "result": result}).to_string();
        let _ = write!(
            stream,
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
    }

    /// Someone writes to the bot.
    fn says(&self, chat: Value, user_id: i64, text: &str) {
        static NEXT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(1);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        self.updates.lock().unwrap().push(json!({
            "update_id": id,
            "message": {
                "message_id": id, "date": now, "chat": chat, "text": text,
                "from": {"id": user_id, "is_bot": false, "first_name": "Ana"},
            },
        }));
    }
}

fn group() -> Value {
    json!({"id": GROUP, "type": "supergroup", "title": "Ops"})
}

struct Setup {
    api: FakeApi,
    fixture: Fixture,
    telegram: Arc<Telegram>,
    _root: tempfile::TempDir,
}

impl Setup {
    async fn new(token: Option<&str>) -> Self {
        let api = FakeApi::start();
        let root = tempfile::tempdir().unwrap();
        let mut fixture = fixture().await;
        Arc::get_mut(&mut fixture.state)
            .unwrap()
            .config
            .telegram
            .root = Some(root.path().join("tg"));
        let config = BotConfig {
            enabled: true,
            api: ApiConfig {
                base_url: api.url.clone(),
                ..ApiConfig::default()
            },
            poll: PollConfig {
                wait: Duration::from_secs(1),
                retry_min: Duration::from_millis(10),
                retry_max: Duration::from_millis(50),
            },
            ..BotConfig::default()
        };
        let telegram = Telegram::start_with(&fixture.state, config, |config, root, host| {
            let token = token.map(|token| BotToken::parse(token).unwrap());
            Bot::start(config, root, token, host)
        });
        assert!(fixture.state.telegram.set(telegram.clone()).is_ok());
        Setup {
            api,
            fixture,
            telegram,
            _root: root,
        }
    }

    async fn connected() -> Self {
        let setup = Self::new(Some(TOKEN)).await;
        let mut status = setup.telegram.bot.subscribe();
        let connected = status.wait_for(|status| matches!(status, Status::Connected { .. }));
        tokio::time::timeout(Duration::from_secs(10), connected)
            .await
            .expect("the bot connects")
            .unwrap();
        setup
    }

    /// A request as the browser of this tenant sends it.
    async fn ask_as(&self, tenant: &Arc<Tenant>, request: Value) -> Result<Value> {
        let mut request = request;
        request["id"] = json!("request-1");
        crate::handle_client(
            &self.fixture.state,
            tenant,
            &mut BrowserContext::default(),
            &mut None,
            #[cfg(feature = "whatsapp")]
            &mut None,
            serde_json::from_value::<ClientRequest>(request)?,
        )
        .await
    }

    async fn ask(&self, request: Value) -> Result<Value> {
        self.ask_as(&self.fixture.tenant, request).await
    }

    async fn until(&self, what: &str, op: &str, done: impl Fn(&Value) -> bool) -> Value {
        for _ in 0..500 {
            let answer = self.ask(json!({"op": op})).await.unwrap();
            if done(&answer) {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    async fn other_tenant(&self) -> Arc<Tenant> {
        self.fixture
            .state
            .tenant("other-scope".into(), Some("other-workspace".into()))
            .await
            .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_panel_can_enroll_enable_bind_and_undo_it_all() {
    let setup = Setup::connected().await;
    let status = setup.ask(json!({"op": "telegram_status"})).await.unwrap();
    assert_eq!(status["type"], "telegram_status");
    assert_eq!(status["state"], "connected");
    assert_eq!(status["username"], "BridgeBot");
    assert_eq!(status["manageable"], true);
    assert!(status["token_file"].as_str().unwrap().ends_with("token"));

    let link = setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    assert_eq!(link["expires_in"], 600);
    let url = link["url"].as_str().unwrap();
    let code = url.strip_prefix("https://t.me/BridgeBot?start=").unwrap();
    setup.api.says(
        json!({"id": 7, "type": "private"}),
        7,
        &format!("/start {code}"),
    );
    let users = setup
        .until("the enrollment", "telegram_users", |answer| {
            answer["users"][0]["id"] == 7
        })
        .await;
    assert_eq!(users["users"][0]["label"], "Ana");

    setup.api.says(group(), 7, "hello");
    let chats = setup
        .until("the group", "telegram_chats", |answer| {
            answer["chats"].as_array().unwrap().len() == 2
        })
        .await;
    let seen = |chats: &Value| {
        let chats = chats["chats"].as_array().unwrap();
        chats
            .iter()
            .find(|chat| chat["id"] == GROUP)
            .unwrap()
            .clone()
    };
    assert_eq!(seen(&chats)["enabled"], false);
    assert_eq!(seen(&chats)["name"], "Ops");
    assert_eq!(seen(&chats)["allowed_speaker"], users["users"][0]);

    let bind = json!({"op": "telegram_bind", "chat_id": GROUP, "conversation_id": "conversation"});
    setup.ask(bind.clone()).await.expect_err("not enabled");
    setup
        .ask(json!({"op": "telegram_set_chat", "chat_id": GROUP, "enabled": true}))
        .await
        .unwrap();
    setup.ask(bind).await.unwrap();
    let chat = seen(&setup.ask(json!({"op": "telegram_chats"})).await.unwrap());
    assert_eq!(chat["enabled"], true);
    assert_eq!(chat["conversation"], "conversation");

    setup
        .ask(json!({"op": "telegram_unbind", "chat_id": GROUP}))
        .await
        .unwrap();
    let chat = seen(&setup.ask(json!({"op": "telegram_chats"})).await.unwrap());
    assert_eq!(chat["conversation"], Value::Null);
    assert_eq!(chat["enabled"], true);
    let left = setup
        .ask(json!({"op": "telegram_remove_user", "user_id": 7}))
        .await
        .unwrap();
    assert_eq!(left["users"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_binding_belongs_to_the_socket_that_made_it() {
    let setup = Setup::connected().await;
    let other = setup.other_tenant().await;
    setup
        .ask(json!({"op": "telegram_set_chat", "chat_id": GROUP, "enabled": true}))
        .await
        .unwrap();
    // Naming another workspace's conversation, or its owner, gets nowhere.
    let bind = json!({
        "op": "telegram_bind", "chat_id": GROUP, "conversation_id": "conversation",
        "owner": setup.fixture.owner,
    });
    let error = setup.ask_as(&other, bind).await.unwrap_err().to_string();
    assert!(
        error.contains("does not exist in this workspace"),
        "{error}"
    );
    assert_eq!(setup.telegram.bot.chats().await.unwrap()[0].owner, None);

    let bind = json!({
        "op": "telegram_bind", "chat_id": GROUP, "conversation_id": "conversation",
        "owner": other.runtime.owner,
    });
    setup.ask(bind).await.unwrap();
    let bound = setup.telegram.bot.chats().await.unwrap().remove(0);
    assert_eq!(bound.owner.as_deref(), Some(setup.fixture.owner.as_str()));

    let list = json!({"op": "telegram_chats"});
    let ours = setup.ask(list.clone()).await.unwrap();
    assert_eq!(ours["chats"][0]["conversation"], "conversation");
    assert_eq!(ours["chats"][0]["bound_elsewhere"], false);
    assert_eq!(ours["chats"][0]["binding_id"], Value::Null);
    let theirs = setup.ask_as(&other, list).await.unwrap();
    assert_eq!(theirs["chats"][0]["conversation"], Value::Null);
    assert_eq!(theirs["chats"][0]["bound_elsewhere"], true);
    for list in [ours, theirs] {
        assert!(!list.to_string().contains(&setup.fixture.owner), "{list}");
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn open_socket(address: std::net::SocketAddr, scope: &str) -> Socket {
    let mut request = format!("ws://{address}/control?t=token")
        .into_client_request()
        .unwrap();
    let headers = request.headers_mut();
    headers.insert(crate::SCOPE_HEADER, scope.parse().unwrap());
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

/// Everything a socket receives until it has been quiet for a moment.
async fn drain(socket: &mut Socket) -> Vec<Value> {
    let mut frames = Vec::new();
    while let Ok(Some(Ok(Message::Text(text)))) =
        tokio::time::timeout(Duration::from_millis(300), socket.next()).await
    {
        frames.push(serde_json::from_str(&text).unwrap());
    }
    frames
}

#[tokio::test(flavor = "multi_thread")]
async fn sockets_get_changes_but_only_the_asker_gets_the_link() {
    let setup = Setup::connected().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = crate::router(setup.fixture.state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let refused = tokio_tungstenite::connect_async(format!("ws://{address}/control?t=wrong"));
    assert!(refused.await.is_err());

    // Same workspace, same bot: still not the same socket.
    let mut asker = open_socket(address, "scope").await;
    let mut other = open_socket(address, "scope").await;
    for socket in [&mut asker, &mut other] {
        let frames = drain(socket).await;
        let status = |frame: &&Value| frame["type"] == "telegram_status";
        assert_eq!(frames.iter().filter(status).count(), 1, "{frames:?}");
    }

    let ask = |op: &str| Message::Text(json!({"id": "one", "op": op}).to_string().into());
    asker.send(ask("telegram_enroll")).await.unwrap();
    let mut heard = drain(&mut asker).await;
    let results: Vec<_> = heard
        .iter()
        .filter(|frame| frame["type"] == "result")
        .collect();
    let url = results[0]["result"]["url"].as_str().unwrap().to_string();
    let code = url.split_once("?start=").unwrap().1.to_string();
    let elsewhere: String = heard
        .iter()
        .filter(|frame| frame["type"] != "result")
        .map(Value::to_string)
        .collect();
    assert!(!elsewhere.contains(&code));

    other.send(ask("telegram_status")).await.unwrap();
    setup.api.says(group(), 9, "hello");
    let mut overheard = drain(&mut other).await;
    assert!(
        overheard
            .iter()
            .any(|frame| *frame == json!({"type": "telegram_changed"})),
        "{overheard:?}"
    );
    setup.telegram.bot.shutdown().await;
    overheard.extend(drain(&mut other).await);
    assert!(overheard.iter().any(|frame| frame["state"] == "stopped"));
    heard.extend(drain(&mut asker).await);
    for frame in &overheard {
        assert!(!frame.to_string().contains(&code), "{frame}");
    }
    for frame in heard.iter().chain(&overheard) {
        assert!(!frame.to_string().contains("secret_part"), "{frame}");
    }
    server.abort();
}

fn code(link: &Value) -> &str {
    link["url"].as_str().unwrap().split_once('=').unwrap().1
}

async fn next(feed: &mut Feed) -> Value {
    let frame = tokio::time::timeout(Duration::from_secs(10), feed.next());
    frame.await.expect("a frame is pushed")
}

fn cancel(link: &Value) -> Value {
    json!({"op": "telegram_cancel_enroll", "enrollment_id": link["enrollment_id"]})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_link_enrolls_nobody() {
    let setup = Setup::connected().await;
    let link = setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    assert_eq!(
        setup.telegram.status()["enrollment_id"],
        link["enrollment_id"]
    );
    assert_eq!(setup.ask(cancel(&link)).await.unwrap()["cancelled"], true);
    assert_eq!(setup.telegram.status()["enrollment_id"], Value::Null);
    assert_eq!(setup.ask(cancel(&link)).await.unwrap()["cancelled"], false);
    let private = json!({"id": 7, "type": "private"});
    setup
        .api
        .says(private, 7, &format!("/start {}", code(&link)));
    setup.api.says(group(), 7, "after it");
    setup
        .until("the later message", "telegram_chats", |answer| {
            answer["chats"][0]["id"] == GROUP
        })
        .await;
    let users = setup.ask(json!({"op": "telegram_users"})).await.unwrap();
    assert_eq!(users["users"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_link_is_announced_and_cannot_cancel_the_new_one() {
    let setup = Setup::connected().await;
    let mut feed = setup.telegram.feed();
    assert_eq!(feed.current()["enrollment_id"], Value::Null);
    let old = setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    assert_eq!(next(&mut feed).await["enrollment_id"], old["enrollment_id"]);
    let new = setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    assert_ne!(old["enrollment_id"], new["enrollment_id"]);
    let pushed = next(&mut feed).await;
    assert_eq!(pushed["enrollment_id"], new["enrollment_id"]);
    assert!(!pushed.to_string().contains(code(&new)));

    assert_eq!(setup.ask(cancel(&old)).await.unwrap()["cancelled"], false);
    assert_eq!(
        setup.telegram.status()["enrollment_id"],
        new["enrollment_id"]
    );
    let private = json!({"id": 7, "type": "private"});
    setup
        .api
        .says(private, 7, &format!("/start {}", code(&new)));
    setup
        .until("the enrollment", "telegram_users", |answer| {
            answer["users"][0]["id"] == 7
        })
        .await;
    setup
        .until("the used link to go", "telegram_status", |status| {
            status["enrollment_id"].is_null()
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn making_and_cancelling_a_link_wait_for_each_other() {
    let setup = Setup::connected().await;
    let link = setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    for request in [cancel(&link), json!({"op": "telegram_enroll"})] {
        // Another request is between changing the code and changing the id.
        let changing = setup.telegram.changing.lock().await;
        let mut waiting = std::pin::pin!(setup.ask(request));
        let early = tokio::time::timeout(Duration::from_millis(50), &mut waiting).await;
        assert!(early.is_err());
        drop(changing);
        waiting.await.unwrap();
        let live = setup.telegram.status()["enrollment_id"].is_string();
        let _changing = setup.telegram.changing.lock().await;
        assert_eq!(setup.telegram.bot.cancel_enrollment().await.unwrap(), live);
    }
}

#[tokio::test]
async fn an_expired_or_stopped_link_has_no_id() {
    let setup = Setup::connected().await;
    let gone = |status: &Value| status["enrollment_id"].is_null();
    setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    // Lets the link's watcher set its timer.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!gone(&setup.telegram.status()));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(601)).await;
    tokio::time::resume();
    setup.until("the expiry", "telegram_status", gone).await;

    setup.ask(json!({"op": "telegram_enroll"})).await.unwrap();
    assert!(!gone(&setup.telegram.status()));
    setup.telegram.bot.shutdown().await;
    setup.until("the stop", "telegram_status", gone).await;
}

/// A second workspace with a conversation of its own, `theirs`.
async fn other_with_conversation(setup: &Setup) -> Arc<Tenant> {
    let other = setup.other_tenant().await;
    create(&other, "theirs").await;
    other
}

/// How `tenant` names the binding it is shown.
async fn seen_by(setup: &Setup, tenant: &Arc<Tenant>) -> Value {
    let list = json!({"op": "telegram_chats"});
    let chats = setup.ask_as(tenant, list).await.unwrap();
    chats["chats"][0]["binding_id"].clone()
}

async fn create(tenant: &Arc<Tenant>, id: &str) {
    tenant
        .create(
            id.into(),
            format!("create-{id}"),
            "codex".into(),
            "Other work".into(),
            None,
            BrowserContext {
                window_id: Some("other-window".into()),
                tab_id: None,
                pane_id: None,
            },
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn another_workspaces_binding_is_only_undone_when_told_to() {
    let setup = Setup::connected().await;
    let other = other_with_conversation(&setup).await;
    create(&setup.fixture.tenant, "second").await;
    let enable = json!({"op": "telegram_set_chat", "chat_id": GROUP, "enabled": true});
    let ours = json!({"op": "telegram_bind", "chat_id": GROUP, "conversation_id": "conversation"});
    for request in [
        json!({"op": "telegram_bind", "chat_id": GROUP, "conversation_id": "theirs"}),
        json!({"op": "telegram_unbind", "chat_id": GROUP}),
        json!({"op": "telegram_set_chat", "chat_id": GROUP, "enabled": false}),
    ] {
        setup.ask(enable.clone()).await.unwrap();
        setup.ask(ours.clone()).await.unwrap();
        let bound = || async {
            let chat = setup.telegram.bot.chats().await.unwrap().remove(0);
            (chat.enabled, chat.owner, chat.conversation)
        };
        let before = bound().await;
        assert_eq!(before.1.as_ref(), Some(&setup.fixture.owner));
        let error = setup.ask_as(&other, request.clone()).await.unwrap_err();
        assert!(error.to_string().contains("another workspace"), "{error}");
        assert_eq!(bound().await, before, "{request}");
        // Enabling what is enabled takes nothing from anyone.
        setup.ask_as(&other, enable.clone()).await.unwrap();
        assert_eq!(bound().await, before);

        // The binding that was confirmed is gone: this is a newer one.
        let second = json!({
            "op": "telegram_bind", "chat_id": GROUP, "conversation_id": "second",
        });
        let mut confirmed = request;
        confirmed["take_over"] = seen_by(&setup, &other).await;
        assert!(confirmed["take_over"].is_string());
        setup.ask(second).await.unwrap();
        let newer = bound().await;
        let error = setup.ask_as(&other, confirmed.clone()).await.unwrap_err();
        assert!(error.to_string().contains("another workspace"), "{error}");
        assert_eq!(bound().await, newer, "{confirmed}");

        confirmed["take_over"] = seen_by(&setup, &other).await;
        setup.ask_as(&other, confirmed.clone()).await.unwrap();
        assert_ne!(bound().await.1, before.1, "{confirmed}");
        // Back to nothing bound; its own binding needs no confirmation.
        let unbind = json!({"op": "telegram_unbind", "chat_id": GROUP});
        setup.ask_as(&other, unbind).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn of_two_workspaces_binding_at_once_one_is_refused() {
    let setup = Arc::new(Setup::connected().await);
    let other = other_with_conversation(&setup).await;
    let enable = json!({"op": "telegram_set_chat", "chat_id": GROUP, "enabled": true});
    setup.ask(enable).await.unwrap();
    for _ in 0..50 {
        let mut tasks = tokio::task::JoinSet::new();
        for (tenant, conversation) in [
            (setup.fixture.tenant.clone(), "conversation"),
            (other.clone(), "theirs"),
        ] {
            let setup = setup.clone();
            tasks.spawn(async move {
                let bind = json!({
                    "op": "telegram_bind", "chat_id": GROUP, "conversation_id": conversation,
                });
                setup.ask_as(&tenant, bind).await.is_ok()
            });
        }
        let bound = tasks.join_all().await;
        assert_eq!(bound.iter().filter(|bound| **bound).count(), 1);
        setup.telegram.bot.unbind_chat(GROUP).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_that_cannot_be_read_are_pushed_to_the_panel() {
    let setup = Setup::connected().await;
    let mut feed = setup.telegram.feed();
    assert_eq!(feed.current()["settings_error"], Value::Null);
    let path = setup.telegram.token_file.with_file_name("settings.json");
    std::fs::write(&path, "{").unwrap();
    // Not something an editor is still writing.
    let file = std::fs::File::options().write(true).open(&path).unwrap();
    file.set_modified(std::time::SystemTime::now() - Duration::from_secs(10))
        .unwrap();
    let pushed = next(&mut feed).await;
    assert_eq!(pushed["state"], "connected");
    let error = pushed["settings_error"].as_str().unwrap();
    assert!(error.contains("EOF while parsing"), "{error}");
    let enable = json!({"op": "telegram_set_chat", "chat_id": GROUP, "enabled": true});
    assert!(setup.ask(enable).await.is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "{");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_bot_is_accepted_by_its_id() {
    let setup = Setup::connected().await;
    let accept = |bot_id: i64| json!({"op": "telegram_acknowledge_bot", "bot_id": bot_id});
    setup.ask(accept(1)).await.expect_err("another bot");
    let status = setup.ask(accept(BOT_ID)).await.unwrap();
    assert_eq!(status["previous_bot_id"], Value::Null);
}

#[tokio::test]
async fn without_a_token_the_panel_is_told_where_to_put_it() {
    let setup = Setup::new(None).await;
    let status = setup.telegram.feed().current();
    assert_eq!(status["state"], "no_token");
    assert_eq!(status["manageable"], true);
    let token_file = status["token_file"].as_str().unwrap();
    assert!(std::path::Path::new(token_file).is_absolute());
    assert_eq!(status["platform"], std::env::consts::FAMILY);
    let error = setup.ask(json!({"op": "telegram_enroll"})).await;
    assert!(error.is_err());
}

#[tokio::test]
async fn off_by_default_and_then_nothing_is_created() {
    let mut fixture = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("tg");
    let state = Arc::get_mut(&mut fixture.state).unwrap();
    state.config.telegram.root = Some(root.clone());
    let telegram = Telegram::start(&fixture.state);
    assert_eq!(telegram.status()["state"], "disabled");
    assert_eq!(telegram.status()["manageable"], false);
    assert!(!root.exists());
    // Returns rather than taking over the process's signals.
    telegram.stop_with_process().await;
}

#[tokio::test]
async fn a_bridge_that_cannot_start_shows_why_and_nothing_else_stops() {
    let mut fixture = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("tg");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("settings.json"), "not json").unwrap();
    let state = Arc::get_mut(&mut fixture.state).unwrap();
    state.config.telegram.enabled = true;
    state.config.telegram.root = Some(root);
    crate::start_bridges(&fixture.state).await;
    let telegram = fixture.state.telegram.get().unwrap();
    let status = telegram.feed().current();
    assert_eq!(status["state"], "error");
    assert_eq!(status["retrying"], false);
    assert!(status["detail"].as_str().unwrap().contains("settings"));
    assert!(telegram.users().await.is_err());
    #[cfg(feature = "whatsapp")]
    assert_eq!(
        fixture.state.whatsapp.get().unwrap().status()["state"],
        "disabled"
    );
}
