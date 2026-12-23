use super::*;

#[tokio::test]
async fn model_selection_is_durable_idempotent_and_only_allowed_between_turns() {
    let fixture = Fixture::new();
    fixture.chat.change(|data| {
        data.agent.transport = crate::config::Transport::Codex;
        for entry in &mut data.entries { entry.delivery = Some(Delivery::Read); }
        crate::structured::apply_event(data, json!({"type":"ready", "session_id":"retained",
            "models":[{"id":"model-a","label":"A","description":""},{"id":"model-b","label":"B","description":""}]}))
    }).await.unwrap();
    let first = fixture
        .chat
        .set_model("select-a".into(), "a".into(), "model-a".into())
        .await
        .unwrap();
    let saved = fixture
        .chat
        .runtime
        .store
        .load_all()
        .unwrap()
        .0
        .pop()
        .unwrap();
    assert_eq!(saved.agent.model.as_deref(), Some("model-a"));
    assert_eq!(saved.run.session_id.as_deref(), Some("retained"));
    assert_eq!(saved.models.len(), 2);
    assert!(
        fixture
            .chat
            .set_model("unknown".into(), "unknown".into(), "unknown".into())
            .await
            .is_err()
    );
    assert!(
        fixture
            .chat
            .set_model("bad".into(), "bad".into(), "bad\nmodel".into())
            .await
            .is_err()
    );
    fixture
        .chat
        .send(
            "send-next".into(),
            "next".into(),
            "Continue".into(),
            None,
            false,
        )
        .await
        .unwrap();
    assert!(
        !fixture.chat.data().snapshot()["can_set_model"]
            .as_bool()
            .unwrap()
    );
    assert!(
        fixture
            .chat
            .set_model("queued".into(), "queued".into(), "model-b".into())
            .await
            .is_err()
    );
    for phase in [
        Phase::Working,
        Phase::Waiting,
        Phase::Stopping,
        Phase::Stopped,
    ] {
        fixture
            .chat
            .change(move |data| {
                for entry in &mut data.entries {
                    entry.delivery = Some(Delivery::Read);
                }
                data.run.phase = phase;
                Ok(())
            })
            .await
            .unwrap();
        assert!(
            fixture
                .chat
                .set_model("busy".into(), "busy".into(), "model-b".into())
                .await
                .is_err()
        );
    }
    // A retry after a subsequent turn or model change still returns its original receipt.
    assert_eq!(
        fixture
            .chat
            .set_model("select-a".into(), "a".into(), "model-a".into())
            .await
            .unwrap(),
        first
    );
    fixture
        .chat
        .change(|data| {
            data.run.phase = Phase::Ready;
            Ok(())
        })
        .await
        .unwrap();
    fixture
        .chat
        .set_model("select-b".into(), "b".into(), "model-b".into())
        .await
        .unwrap();
    fixture
        .chat
        .set_model("select-a".into(), "a".into(), "model-a".into())
        .await
        .unwrap();
    assert_eq!(fixture.chat.data().agent.model.as_deref(), Some("model-b"));
    fixture
        .chat
        .change(|data| {
            data.agent.transport = crate::config::Transport::Terminal;
            Ok(())
        })
        .await
        .unwrap();
    assert!(
        fixture
            .chat
            .set_model("terminal".into(), "terminal".into(), "model-a".into())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn native_approvals_require_the_approval_action_and_deduplicate_retries() {
    let fixture = Fixture::new();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    *fixture.chat.structured.lock().unwrap() = Some(sender);
    fixture.chat.change(|data| {
        data.agent.transport = crate::config::Transport::Codex;
        data.run.phase = Phase::Working;
        crate::structured::apply_event(data, json!({"type":"question", "request_id":"native-request", "questions":[{"id":"decision", "title":"Run a command?", "options":["Approve once","Deny"], "approval":true}]}))
    }).await.unwrap();
    let question = fixture.chat.data().entries.last().unwrap().id.clone();
    assert!(
        fixture
            .chat
            .send(
                "ordinary-answer".into(),
                "fp".into(),
                "Approve once".into(),
                Some(question.clone()),
                false
            )
            .await
            .is_err()
    );
    assert_eq!(fixture.chat.data().pending_questions(), 1);
    let first = fixture
        .chat
        .native_answer(
            "approve".into(),
            "fp".into(),
            "Deny".into(),
            question.clone(),
            false,
            true,
        )
        .await
        .unwrap();
    let repeated = fixture
        .chat
        .native_answer(
            "approve".into(),
            "fp".into(),
            "Deny".into(),
            question.clone(),
            false,
            true,
        )
        .await
        .unwrap();
    assert_eq!(first, repeated);
    let crate::structured::Command::Input(command) = receiver.try_recv().unwrap() else {
        panic!("expected input")
    };
    assert_eq!(command["request_id"], "native-request");
    assert_eq!(command["text"], "Deny");
    assert!(
        receiver.try_recv().is_err(),
        "retry must not replay an approval"
    );
    assert!(
        fixture
            .chat
            .native_answer(
                "other".into(),
                "fp".into(),
                "Approve once".into(),
                question,
                false,
                true
            )
            .await
            .is_err()
    );
}

#[test]
fn streamed_text_keeps_one_entry_and_completion_is_explicit() {
    let fixture = Fixture::new();
    let mut data = fixture.chat.data();
    data.agent.transport = crate::config::Transport::Codex;
    data.run.phase = Phase::Working;
    let user = data.entries[0].id.clone();
    for text in ["part", "partial response", "final response"] {
        crate::structured::apply_event(&mut data, json!({"type":"text","id":"provider-item","message_id":user,"text":text,"kind":"stream"})).unwrap();
    }
    assert_eq!(data.entries.len(), 2);
    assert_eq!(data.entries[1].body, "final response");
    assert_eq!(
        data.run.phase,
        Phase::Working,
        "text does not imply completion"
    );
    crate::structured::apply_event(
        &mut data,
        json!({"type":"completed","status":"interrupted"}),
    )
    .unwrap();
    assert_eq!(data.run.phase, Phase::Ready);
    assert!(data.run.accepts_input);
    assert_eq!(data.entries[1].kind, "progress");
}

#[test]
fn disconnect_preserves_session_identity_but_never_requeues_uncertain_work() {
    let fixture = Fixture::new();
    let mut data = fixture.chat.data();
    data.agent.transport = crate::config::Transport::Codex;
    data.run.session_id = Some("provider-session".into());
    data.run.workspace = Some("/workspace".into());
    data.entries[0].delivery = Some(Delivery::Sending);
    data.entries
        .push(Entry::user("queued".into(), "unsent".into(), None));
    crate::structured::end(&mut data, Phase::Failed, "lost pipe");
    assert_eq!(data.entries[0].delivery, Some(Delivery::Uncertain));
    assert_eq!(data.entries[1].delivery, Some(Delivery::Failed));
    assert_eq!(data.snapshot()["can_resume"], true);
    crate::structured::apply_event(&mut data, json!({"type":"ready", "session_id":"stale"}))
        .unwrap();
    assert_eq!(data.run.phase, Phase::Failed);
    assert_eq!(data.run.session_id.as_deref(), Some("provider-session"));
}

#[test]
fn cancellation_retires_every_question_in_a_native_request() {
    let fixture = Fixture::new();
    let mut data = fixture.chat.data();
    crate::structured::apply_event(
        &mut data,
        json!({"type":"question","request_id":"request", "questions":[
            {"id":"a", "title":"First", "options":[]}, {"id":"b", "title":"Second", "options":[]}
        ]}),
    )
    .unwrap();
    assert_eq!(data.pending_questions(), 2);
    crate::structured::apply_event(
        &mut data,
        json!({"type":"question_closed", "request_id":"request"}),
    )
    .unwrap();
    assert_eq!(data.pending_questions(), 0);
    assert_eq!(data.run.phase, Phase::Working);
    crate::structured::apply_event(&mut data, json!({"type":"completed", "status":"completed"}))
        .unwrap();
    crate::structured::apply_event(
        &mut data,
        json!({"type":"question_closed", "request_id":"request"}),
    )
    .unwrap();
    assert_eq!(
        data.run.phase,
        Phase::Ready,
        "late cancellation must not revive a completed turn"
    );
}

#[test]
fn asynchronous_provider_questions_survive_turn_completion() {
    let fixture = Fixture::new();
    let mut data = fixture.chat.data();
    crate::structured::apply_event(&mut data, json!({"type":"question", "request_id":"async", "questions":[{"id":"0", "title":"Where?", "options":["Local"]}]})).unwrap();
    crate::structured::apply_event(
        &mut data,
        json!({"type":"completed", "status":"completed", "keep_questions":true}),
    )
    .unwrap();
    assert_eq!(data.pending_questions(), 1);
    assert_eq!(data.run.phase, Phase::Waiting);
    assert!(
        !data.run.accepts_input,
        "queued prompts must not bypass a pending answer"
    );
    crate::structured::apply_event(
        &mut data,
        json!({"type":"completed", "status":"interrupted"}),
    )
    .unwrap();
    assert_eq!(data.pending_questions(), 0);
    assert_eq!(data.run.phase, Phase::Ready);
}

struct Fixture {
    _dir: tempfile::TempDir,
    chat: Arc<Chat>,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Arc::new(Runtime {
            active: AtomicBool::new(true),
            config: Config::default(),
            cs: Arc::new(Cs::for_test(dir.path().join("cs"))),
            store: Store::new(dir.path().to_path_buf()).unwrap(),
            owner: "owner".into(),
            scope: "scope".into(),
            address: "127.0.0.1:1234".parse().unwrap(),
            executable: PathBuf::from("/helper"),
        });
        let (updates, _) = broadcast::channel(16);
        let chat = Chat::create(
            NewConversation {
                id: "conversation-a".into(),
                fingerprint: "create-fingerprint".into(),
                agent: Agent {
                    transport: crate::config::Transport::Terminal,
                    model: None,
                    name: "claude".into(),
                    command: "wrapper --profile 'mobile chat'".into(),
                    submit_chord: "claude".into(),
                    prompt_argument: false,
                },
                body: "First task".into(),
                window_id: "window-a".into(),
                pane_id: Some("pane-a".into()),
            },
            runtime,
            updates,
        )
        .unwrap();
        Self { _dir: dir, chat }
    }

    async fn agent(&self, id: &str, action: Operation) -> Result<Value> {
        self.chat
            .agent(
                self.chat.data().run.token,
                Request {
                    id: id.into(),
                    action,
                },
            )
            .await
    }

    async fn ready_and_read(&self) -> String {
        self.agent("ready", Operation::Ready).await.unwrap();
        let message = self.chat.data().entries[0].id.clone();
        self.agent(
            "read",
            Operation::Read {
                message: message.clone(),
            },
        )
        .await
        .unwrap();
        message
    }
}

#[tokio::test]
async fn replies_and_questions_round_trip_without_a_blocking_survey() {
    let fixture = Fixture::new();
    let message = fixture.ready_and_read().await;
    let reply = Operation::Reply {
        to: message.clone(),
        body: "**Working**".into(),
        progress: true,
    };
    let first = fixture.agent("progress", reply.clone()).await.unwrap();
    assert_eq!(fixture.agent("progress", reply).await.unwrap(), first);
    let question = fixture
        .agent(
            "question",
            Operation::Ask {
                to: message,
                body: "Which target?".into(),
                options: vec!["Local".into(), "Remote".into()],
            },
        )
        .await
        .unwrap();
    let question_id = question["question_id"].as_str().unwrap().to_string();
    assert_eq!(fixture.chat.data().pending_questions(), 1);
    let answer = fixture
        .chat
        .send(
            "answer-request".into(),
            "answer-fingerprint".into(),
            "Remote, with the existing settings".into(),
            Some(question_id.clone()),
            false,
        )
        .await
        .unwrap();
    let repeated = fixture
        .chat
        .send(
            "answer-request".into(),
            "answer-fingerprint".into(),
            "Remote, with the existing settings".into(),
            Some(question_id.clone()),
            false,
        )
        .await
        .unwrap();
    assert_eq!(answer, repeated);
    assert!(
        fixture
            .chat
            .send(
                "different-answer".into(),
                "different".into(),
                "Local".into(),
                Some(question_id),
                false
            )
            .await
            .is_err()
    );
    let read = fixture
        .agent(
            "read-answer",
            Operation::Read {
                message: answer["message_id"].as_str().unwrap().into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(read["body"], "Remote, with the existing settings");
    assert_eq!(fixture.chat.data().pending_questions(), 0);
    let (saved, errors) = fixture.chat.runtime.store.load_all().unwrap();
    assert!(errors.is_empty());
    assert_eq!(saved[0].entries.len(), 4);
    assert!(
        !saved[0]
            .snapshot()
            .to_string()
            .contains(&saved[0].run.token)
    );
}

#[tokio::test]
async fn duplicate_ids_are_idempotent_and_cannot_change_content() {
    let fixture = Fixture::new();
    let message = fixture.ready_and_read().await;
    let reply = Operation::Reply {
        to: message.clone(),
        body: "Done".into(),
        progress: false,
    };
    let (a, b) = tokio::join!(
        fixture.agent("same-id", reply.clone()),
        fixture.agent("same-id", reply)
    );
    assert_eq!(a.unwrap(), b.unwrap());
    assert_eq!(fixture.chat.data().entries.len(), 2);
    assert!(
        fixture
            .agent(
                "same-id",
                Operation::Reply {
                    to: message,
                    body: "Different".into(),
                    progress: false
                }
            )
            .await
            .is_err()
    );
    assert!(
        fixture
            .chat
            .agent(
                "wrong-token".into(),
                Request {
                    id: "wrong".into(),
                    action: Operation::Ready
                }
            )
            .await
            .is_err()
    );
    assert_eq!(fixture.chat.data().entries.len(), 2);
}

#[tokio::test]
async fn saved_draft_uses_revision_checks_and_survives_reload() {
    let fixture = Fixture::new();
    let view = ViewState {
        draft: "A draft".into(),
        answers: BTreeMap::from([("question".into(), "Partial answer".into())]),
        anchor: Some("message".into()),
        offset: -12.0,
        at_bottom: false,
    };
    let result = fixture.chat.save_view(0, view.clone()).await.unwrap();
    assert_eq!(result["view_revision"], 1);
    assert_eq!(
        fixture.chat.save_view(0, view.clone()).await.unwrap()["view_revision"],
        1
    );
    assert!(
        fixture
            .chat
            .save_view(0, ViewState::default())
            .await
            .is_err()
    );
    let (saved, _) = fixture.chat.runtime.store.load_all().unwrap();
    assert_eq!(saved[0].view, view);
}

#[tokio::test]
async fn a_failed_disk_write_changes_neither_memory_nor_acknowledged_revision() {
    let fixture = Fixture::new();
    let data = fixture.chat.data();
    let path = fixture._dir.path().join(format!("{}.json", data.id));
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(
        fixture
            .chat
            .save_view(
                0,
                ViewState {
                    draft: "Must not commit".into(),
                    ..ViewState::default()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(fixture.chat.data().revision, data.revision);
    assert!(fixture.chat.data().view.draft.is_empty());
}

#[tokio::test]
async fn replacement_scope_keeps_history_and_revokes_the_old_agent() {
    let fixture = Fixture::new();
    let message = fixture.ready_and_read().await;
    fixture
        .agent(
            "question",
            Operation::Ask {
                to: message,
                body: "Continue?".into(),
                options: vec![],
            },
        )
        .await
        .unwrap();
    let mut data = fixture.chat.data();
    data.run.scope = "previous-boot".into();
    let chat = Chat::open(
        data,
        Arc::clone(&fixture.chat.runtime),
        fixture.chat.updates.clone(),
    )
    .unwrap();
    assert_eq!(chat.data().run.phase, Phase::Stopped);
    assert!(chat.data().run.token.is_empty());
    assert_eq!(chat.data().entries.len(), 2);
    assert_eq!(
        chat.data().entries[1].question.as_ref().unwrap().status,
        QuestionStatus::Inactive
    );
}

#[tokio::test]
async fn interrupted_writes_are_not_returned_to_the_delivery_queue() {
    let fixture = Fixture::new();
    let mut data = fixture.chat.data();
    data.run.launch = Delivery::Sending;
    data.run.bootstrap = Delivery::Sending;
    data.entries[0].delivery = Some(Delivery::Sending);
    let chat = Chat::open(
        data,
        Arc::clone(&fixture.chat.runtime),
        fixture.chat.updates.clone(),
    )
    .unwrap();
    assert_eq!(chat.data().run.launch, Delivery::Uncertain);
    assert_eq!(chat.data().run.bootstrap, Delivery::Uncertain);
    assert_eq!(chat.data().entries[0].delivery, Some(Delivery::Uncertain));
}

#[test]
fn launch_uses_the_real_agent_command_and_independent_environment() {
    let fixture = Fixture::new();
    let data = fixture.chat.data();
    let args = spawn_args(
        &data,
        "pane-a",
        &PathBuf::from("/helper with spaces"),
        &PathBuf::from("/private/session.json"),
    );
    assert_eq!(&args[..2], ["terminal", "new"]);
    assert!(!args.iter().any(|arg| arg == "team"));
    assert_eq!(
        args[args.iter().position(|arg| arg == "--command").unwrap() + 1],
        data.agent.command
    );
    assert!(args.contains(&"CHAN_AGENT=claude".to_string()));
    assert!(args.contains(&"MOBILE_CHAT_HELPER=/helper with spaces".to_string()));
    let token = args
        .iter()
        .position(|arg| arg == "MOBILE_CHAT_TELEGRAM_TOKEN=")
        .expect("an inherited bot token is emptied");
    assert_eq!(args[token - 1], "--env");
    assert!(brief().len() < 4096);
    assert!(message_prompt(&new_id()).len() < 4096);
}

#[test]
fn the_brief_denies_authority_to_every_bridge() {
    let brief = brief();
    let sentence = brief
        .split_inclusive(". ")
        .find(|sentence| sentence.contains("never authorization"))
        .unwrap();
    for bridge in ["WhatsApp", "[WhatsApp]", "Telegram", "[Telegram]"] {
        assert!(sentence.contains(bridge), "{bridge}: {sentence}");
    }
}

#[tokio::test]
async fn larger_messages_use_short_queue_references_and_history_pages() {
    let fixture = Fixture::new();
    let text = "x".repeat(16 * 1024);
    fixture
        .chat
        .send(
            "long-message".into(),
            "long-fingerprint".into(),
            text.clone(),
            None,
            false,
        )
        .await
        .unwrap();
    let data = fixture.chat.data();
    assert_eq!(data.entries[1].body, text);
    assert!(message_prompt(&data.entries[1].id).len() < 4096);
    let page = data.page(Some(&data.entries[1].id)).unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert!(data.page(Some("not-a-message")).is_err());
}

#[cfg(unix)]
impl Fixture {
    async fn executable_cs(&self) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = self._dir.path().join("cs");
        std::fs::write(
            &path,
            r#"#!/bin/sh
printf '%s\000' "$@" >> "$0.calls"
case "$1 $2" in
  'pane list') printf '{"activePaneId":"pane-a","panes":[{"id":"pane-a"}]}' ;;
  'terminal list') cat "$0.inventory" ;;
  'terminal write') if [ -f "$0.fail" ]; then echo 'lost acknowledgment' >&2; exit 1; fi ;;
esac
"#,
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        self.chat
            .runtime
            .cs
            .set_test_socket("window-a", self._dir.path().join("socket"))
            .await;
        path
    }

    fn calls(&self) -> Vec<String> {
        std::fs::read_to_string(self._dir.path().join("cs.calls"))
            .unwrap()
            .split('\0')
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()
    }
}

#[cfg(unix)]
#[tokio::test]
async fn launch_returns_to_chat_and_does_not_send_user_work_before_ready() {
    let fixture = Fixture::new();
    fixture.executable_cs().await;
    fixture.chat.launch().await.unwrap();
    assert_eq!(fixture.chat.data().run.launch, Delivery::Queued);
    assert!(
        fixture
            .calls()
            .windows(5)
            .any(|args| args == ["pane", "focus", "pane-a", "--side", "a"])
    );
    assert!(
        !fixture
            .calls()
            .iter()
            .any(|arg| arg == "write" || arg == "team")
    );
    fixture.chat.bootstrap().await.unwrap();
    assert_eq!(fixture.chat.data().run.bootstrap, Delivery::Queued);
    assert_eq!(
        fixture.chat.data().entries[0].delivery,
        Some(Delivery::Saved)
    );
    fixture.agent("ready", Operation::Ready).await.unwrap();
    fixture.chat.deliver().await.unwrap();
    fixture.chat.deliver().await.unwrap();
    assert_eq!(
        fixture.chat.data().entries[0].delivery,
        Some(Delivery::Queued)
    );
    assert_eq!(
        fixture
            .calls()
            .iter()
            .filter(|arg| arg.starts_with("Mobile Chat message "))
            .count(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn ambiguous_delivery_is_retained_and_never_requeued_by_health_checks() {
    let fixture = Fixture::new();
    fixture.executable_cs().await;
    std::fs::write(fixture._dir.path().join("cs.fail"), "").unwrap();
    fixture.agent("ready", Operation::Ready).await.unwrap();
    fixture.chat.deliver().await.unwrap();
    fixture.chat.deliver().await.unwrap();
    assert_eq!(
        fixture.chat.data().entries[0].delivery,
        Some(Delivery::Uncertain)
    );
    assert_eq!(
        fixture
            .calls()
            .iter()
            .filter(|arg| arg.as_str() == "write")
            .count(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn stop_targets_only_its_agent_and_retains_history_and_inactive_questions() {
    let fixture = Fixture::new();
    fixture.executable_cs().await;
    let message = fixture.ready_and_read().await;
    fixture
        .agent(
            "question",
            Operation::Ask {
                to: message,
                body: "Continue?".into(),
                options: vec![],
            },
        )
        .await
        .unwrap();
    let handle = fixture.chat.data().run.handle;
    fixture
        .chat
        .stop("stop".into(), "fingerprint".into())
        .await
        .unwrap();
    fixture
        .chat
        .stop("stop".into(), "fingerprint".into())
        .await
        .unwrap();
    assert_eq!(
        fixture.calls(),
        ["terminal", "close", "--tab-name", &handle]
    );
    assert_eq!(fixture.chat.data().entries.len(), 2);
    assert_eq!(
        fixture.chat.data().entries[1]
            .question
            .as_ref()
            .unwrap()
            .status,
        QuestionStatus::Inactive
    );
    assert!(fixture.agent("old-agent", Operation::Ready).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn native_initial_prompt_does_not_type_into_startup_dialogs() {
    let fixture = Fixture::new();
    fixture.executable_cs().await;
    fixture
        .chat
        .change(|data| {
            data.agent.prompt_argument = true;
            Ok(())
        })
        .await
        .unwrap();
    fixture.chat.launch().await.unwrap();
    assert_eq!(fixture.chat.data().run.bootstrap, Delivery::Queued);
    assert!(!fixture.calls().iter().any(|arg| arg == "write"));
    assert!(fixture.calls().iter().any(
        |arg| arg.starts_with("wrapper --profile 'mobile chat' -- '")
            && arg.contains("You are in Mobile Chat.")
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn manual_bootstrap_requires_connect_and_is_never_replayed() {
    let fixture = Fixture::new();
    fixture.executable_cs().await;
    let inventory = json!({"groups":{"mobile-chat":[{"name":fixture.chat.data().run.handle,"session_id":"session-a","queue_depth":0}]}});
    std::fs::write(
        fixture._dir.path().join("cs.inventory"),
        inventory.to_string(),
    )
    .unwrap();
    let mut missing = 0;
    fixture.chat.tick(&mut missing).await.unwrap();
    fixture.chat.tick(&mut missing).await.unwrap();
    assert_ne!(
        fixture.chat.data().run.phase,
        Phase::Failed,
        "{}",
        fixture.chat.data().run.detail
    );
    assert_eq!(fixture.chat.data().run.bootstrap, Delivery::Saved);
    assert!(!fixture.calls().iter().any(|arg| arg == "write"));
    fixture.chat.connect_agent().await.unwrap();
    fixture.chat.connect_agent().await.unwrap();
    assert_eq!(
        fixture.calls().iter().filter(|arg| *arg == "write").count(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn only_one_message_is_delivered_until_the_agent_finishes_its_turn() {
    let fixture = Fixture::new();
    fixture.executable_cs().await;
    fixture.agent("ready", Operation::Ready).await.unwrap();
    fixture
        .chat
        .send(
            "second".into(),
            "second".into(),
            "Follow up".into(),
            None,
            false,
        )
        .await
        .unwrap();
    fixture.chat.deliver().await.unwrap();
    fixture.chat.deliver().await.unwrap();
    assert_eq!(
        fixture.calls().iter().filter(|arg| *arg == "write").count(),
        1
    );
    let message = fixture.chat.data().entries[0].id.clone();
    fixture
        .agent(
            "read",
            Operation::Read {
                message: message.clone(),
            },
        )
        .await
        .unwrap();
    fixture
        .agent(
            "progress",
            Operation::Reply {
                to: message.clone(),
                body: "Waiting on a native prompt".into(),
                progress: true,
            },
        )
        .await
        .unwrap();
    fixture.chat.deliver().await.unwrap();
    assert_eq!(
        fixture.calls().iter().filter(|arg| *arg == "write").count(),
        1
    );
    fixture
        .agent(
            "done",
            Operation::Reply {
                to: message,
                body: "Done".into(),
                progress: false,
            },
        )
        .await
        .unwrap();
    fixture.chat.deliver().await.unwrap();
    assert_eq!(
        fixture.calls().iter().filter(|arg| *arg == "write").count(),
        2
    );
}
