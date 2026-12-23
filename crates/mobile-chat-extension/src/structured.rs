//! One owned JSONL subprocess per structured conversation.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

use crate::model::*;
use crate::session::{Chat, Runtime};

pub(crate) enum Command {
    Input(Value),
    Stop(oneshot::Sender<()>),
}

pub(crate) struct Process {
    pub(crate) child: tokio::process::Child,
    #[cfg(unix)]
    group: Option<rustix::process::Pid>,
}

impl Process {
    fn kill(&mut self) {
        #[cfg(unix)]
        if let Some(group) = self.group.take() {
            let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
        }
        let _ = self.child.start_kill();
    }

    async fn stop(&mut self) {
        self.kill();
        let _ = self.child.wait().await;
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Fallback for task cancellation. Normal shutdown first asks the
        // provider to cancel tools, which may have separate process groups.
        self.kill();
    }
}

pub(crate) fn end(data: &mut Conversation, phase: Phase, detail: impl Into<String>) {
    data.stop(phase, detail);
    data.run.accepts_input = false;
    for entry in &mut data.entries {
        if entry.kind == "stream" {
            entry.kind = "progress".into();
        }
        if entry.delivery == Some(Delivery::Saved) {
            entry.delivery = Some(Delivery::Failed);
            entry.detail =
                "Not sent. Resume the session, then send a new message if needed.".into();
        }
    }
}

fn bridge_path(runtime: &Runtime) -> PathBuf {
    std::env::var_os("MOBILE_CHAT_ADAPTER")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            runtime
                .executable
                .parent()
                .expect("executable directory")
                .join("adapters/bridge.mjs")
        })
}

pub(crate) fn spawn(runtime: &Runtime, cwd: &std::path::Path) -> Result<Process> {
    let path = bridge_path(runtime);
    if !path.is_file() {
        bail!(
            "Missing {}. Reinstall the extension including its adapters",
            path.display()
        );
    }
    let mut command = crate::child::command(
        std::env::var_os("MOBILE_CHAT_NODE").unwrap_or_else(|| "node".into()),
    );
    command
        .arg(path)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);
    let child = command
        .spawn()
        .context("Starting Node adapter (Node 22 or later is required)")?;
    Ok(Process {
        #[cfg(unix)]
        group: Some(
            rustix::process::Pid::from_raw(child.id().context("Missing adapter PID")? as i32)
                .context("Invalid adapter PID")?,
        ),
        child,
    })
}

pub(crate) async fn models(
    runtime: &Runtime,
    agent: &crate::config::Agent,
    window: &str,
) -> Result<Vec<ModelChoice>> {
    runtime.ensure_active()?;
    if !agent.transport.structured() {
        return Ok(Vec::new());
    }
    let cwd = runtime.cs.workspace(window).await?;
    let mut process = spawn(runtime, &cwd)?;
    let mut input = process.child.stdin.take().context("Adapter stdin")?;
    let output = process.child.stdout.take().context("Adapter stdout")?;
    let mut stderr = process.child.stderr.take().context("Adapter stderr")?;
    let drain = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
    });
    let result = tokio::time::timeout(Duration::from_secs(45), async {
        write(
            &mut input,
            &json!({"type":"start", "catalog_only":true,
            "transport":agent.transport, "command":agent.command, "cwd":cwd,
            "model":agent.model}),
        )
        .await?;
        let mut bytes = Vec::new();
        output
            .take((MAX_FRAME + 1) as u64)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() > MAX_FRAME {
            bail!("Model catalog exceeds 1 MiB");
        }
        let event: Value = serde_json::from_slice(&bytes).context("Reading model catalog")?;
        if event["type"] != "models" {
            bail!(
                "{}",
                event["message"]
                    .as_str()
                    .unwrap_or("Invalid model catalog response")
            );
        }
        let models: Vec<ModelChoice> = serde_json::from_value(event["models"].clone())?;
        runtime.ensure_active()?;
        Ok(models)
    })
    .await
    .context("Model discovery timed out")
    .and_then(|result| result);
    shutdown(&mut process, &mut input).await;
    drain.abort();
    result
}

pub(crate) async fn run(
    weak: Weak<Chat>,
    runtime: Arc<Runtime>,
    mut commands: mpsc::Receiver<Command>,
) {
    let result = drive(&weak, &runtime, &mut commands).await;
    if let Err(error) = result
        && let Some(chat) = weak.upgrade()
    {
        let detail = format!(
            "Structured session disconnected: {error:#}. Unconfirmed messages will not be replayed."
        );
        let _ = chat
            .change(move |data| {
                end(data, Phase::Failed, detail);
                Ok(())
            })
            .await;
    }
}

async fn drive(
    weak: &Weak<Chat>,
    runtime: &Runtime,
    commands: &mut mpsc::Receiver<Command>,
) -> Result<()> {
    let chat = weak.upgrade().context("Conversation was closed")?;
    let data = chat.data();
    let context = runtime.cs.agent_context(&data.run.window_id).await?;
    let cwd = context.workspace;
    if data
        .run
        .workspace
        .as_ref()
        .is_some_and(|saved| Some(saved.as_str()) != cwd.to_str())
    {
        bail!("The agent session belongs to a different workspace");
    }
    let directory = cwd
        .to_str()
        .context("Workspace path is not UTF-8")?
        .to_string();
    let start = json!({"type":"start", "transport":data.agent.transport, "command":data.agent.command,
        "model":data.agent.model, "cwd":directory, "session_id":data.run.session_id, "chan_env":context.env});
    chat.change(move |data| {
        data.run.workspace = Some(directory);
        data.run.launch = Delivery::Sending;
        data.run.phase = Phase::Connecting;
        data.run.detail = "Starting structured session.".into();
        Ok(())
    })
    .await?;
    drop(chat);
    let mut process = spawn(runtime, &cwd)?;
    let mut input = process.child.stdin.take().context("Adapter stdin")?;
    let stdout = process.child.stdout.take().context("Adapter stdout")?;
    let mut stderr = process.child.stderr.take().context("Adapter stderr")?;
    // Drain stderr concurrently without allowing an unbounded diagnostic buffer.
    let diagnostics = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&diagnostics);
    let drain = tokio::spawn(async move {
        let mut bytes = [0; 4096];
        while let Ok(length) = stderr.read(&mut bytes).await {
            if length == 0 {
                break;
            }
            let mut tail = captured.lock().expect("diagnostics lock");
            tail.extend_from_slice(&bytes[..length]);
            if tail.len() > 8192 {
                let excess = tail.len() - 8192;
                tail.drain(..excess);
            }
        }
    });
    struct Drain(tokio::task::JoinHandle<()>);
    impl Drop for Drain {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _drain = Drain(drain);
    write(&mut input, &start).await?;
    let mut output = BufReader::new(stdout);
    let mut frame = Vec::new();
    let mut ready = false;
    let deadline = tokio::time::Instant::now()
        + Duration::from_secs(runtime.config.health.boot_timeout_secs.max(30));
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let result = loop {
        tokio::select! {
            received = commands.recv() => match received {
                Some(Command::Stop(ack)) => {
                    shutdown(&mut process, &mut input).await;
                    let _ = ack.send(());
                    return Ok(());
                }
                Some(Command::Input(value)) => {
                    if let Err(error) = write(&mut input, &value).await { break Err(error); }
                }
                None => break Ok(()),
            },
            bytes = output.fill_buf() => {
                let bytes = match bytes { Ok(bytes) => bytes, Err(error) => break Err(error.into()) };
                if bytes.is_empty() {
                    let diagnostic = String::from_utf8_lossy(&diagnostics.lock().expect("diagnostics lock")).into_owned();
                    break Err(anyhow::anyhow!("Adapter exited. {diagnostic}"));
                }
                let length = bytes.iter().position(|byte| *byte == b'\n').map_or(bytes.len(), |i| i + 1);
                frame.extend_from_slice(&bytes[..length]);
                output.consume(length);
                if frame.len() > MAX_FRAME { break Err(anyhow::anyhow!("Adapter frame exceeds 1 MiB")); }
                if frame.last() != Some(&b'\n') { continue; }
                let event: Value = match serde_json::from_slice(&frame) { Ok(value) => value, Err(error) => break Err(error.into()) };
                frame.clear();
                if event["type"] == "fatal" { break Err(anyhow::anyhow!("{}", event["message"].as_str().unwrap_or("Agent error"))); }
                if event["type"] == "ready" { ready = true; }
                let Some(chat) = weak.upgrade() else { break Ok(()) };
                if let Err(error) = chat.change(move |data| apply_event(data, event)).await { break Err(error); }
            }
            _ = tick.tick() => {
                if runtime.ensure_active().is_err() { break Ok(()); }
                if !ready {
                    if tokio::time::Instant::now() >= deadline { break Err(anyhow::anyhow!("Agent initialization timed out")); }
                    continue;
                }
                let Some(chat) = weak.upgrade() else { break Ok(()) };
                // Never block the actor on Stop, which waits for this actor's
                // acknowledgement while holding the command gate.
                let Ok(_command) = chat.commands.try_lock() else { continue };
                let Some(entry) = chat.next_structured_message() else { continue };
                let message_id = entry.id.clone();
                let message = json!({"type":"send", "message_id":message_id, "text":entry.body, "model":chat.data().agent.model});
                if let Err(error) = chat.change(move |data| {
                    let entry = data.entries.iter_mut().find(|entry| entry.id == message_id).context("Message disappeared")?;
                    entry.delivery = Some(Delivery::Sending);
                    data.run.phase = Phase::Working;
                    data.run.accepts_input = false;
                    data.run.detail.clear();
                    Ok(())
                }).await { break Err(error); }
                if let Err(error) = write(&mut input, &message).await { break Err(error); }
            }
        }
    };
    shutdown(&mut process, &mut input).await;
    result
}

async fn shutdown(process: &mut Process, input: &mut tokio::process::ChildStdin) {
    let _ = tokio::time::timeout(
        Duration::from_secs(1),
        input.write_all(b"{\"type\":\"stop\"}\n"),
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(7), process.child.wait()).await;
    process.stop().await;
}

async fn write(input: &mut tokio::process::ChildStdin, value: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.push(b'\n');
    tokio::time::timeout(Duration::from_secs(10), input.write_all(&bytes))
        .await
        .context("Agent input stalled")??;
    Ok(())
}

fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .with_context(|| format!("Missing adapter field {name}"))
}

pub(crate) fn apply_event(data: &mut Conversation, event: Value) -> Result<()> {
    // Stop owns the final state; already-buffered provider events cannot revive it.
    if data.run.phase.ended() || data.run.phase == Phase::Stopping {
        return Ok(());
    }
    match field(&event, "type")? {
        "ready" | "session" => {
            if let Some(session) = event["session_id"].as_str() {
                data.run.session_id = Some(session.into());
            }
            if event["type"] == "ready" {
                data.models = serde_json::from_value(
                    event.get("models").cloned().unwrap_or_else(|| json!([])),
                )?;
                data.run.launch = Delivery::Read;
                data.run.bootstrap = Delivery::Read;
                data.run.phase = Phase::Ready;
                data.run.accepts_input = true;
                data.run.detail.clear();
            }
        }
        "accepted" | "answer_ack" => {
            let id = field(&event, "message_id")?;
            let entry = data
                .entries
                .iter_mut()
                .find(|entry| entry.id == id)
                .context("Unknown accepted message")?;
            entry.delivery = Some(Delivery::Read);
        }
        "text" => {
            let text = field(&event, "text")?;
            check_body(text)?;
            let id = format!("native-{}", digest(field(&event, "id")?.as_bytes()));
            let reply_to = field(&event, "message_id")?.to_string();
            let kind = match event["kind"].as_str() {
                Some("reply") => "reply",
                Some("stream") => "stream",
                _ => "progress",
            };
            if let Some(entry) = data.entries.iter_mut().find(|entry| entry.id == id) {
                entry.body = text.into();
                entry.kind = kind.into();
            } else {
                data.entries.push(Entry {
                    id,
                    role: "assistant".into(),
                    kind: kind.into(),
                    body: text.into(),
                    created_at: now(),
                    reply_to: Some(reply_to),
                    delivery: None,
                    detail: String::new(),
                    question: None,
                });
            }
        }
        "question" => {
            let request_id = field(&event, "request_id")?;
            let questions = event["questions"]
                .as_array()
                .context("Missing native questions")?;
            if questions.is_empty() || questions.len() > 20 {
                bail!("Invalid native question count");
            }
            for question in questions {
                let title = field(question, "title")?;
                check_body(title)?;
                let options: Vec<String> = serde_json::from_value(question["options"].clone())?;
                let native = NativeQuestion {
                    request_id: request_id.into(),
                    question_id: field(question, "id")?.into(),
                    approval: question["approval"] == true,
                    multi_select: question["multi_select"] == true,
                };
                data.entries.push(Entry {
                    id: new_id(),
                    role: "assistant".into(),
                    kind: if native.approval {
                        "approval"
                    } else {
                        "question"
                    }
                    .into(),
                    body: title.into(),
                    created_at: now(),
                    reply_to: None,
                    delivery: None,
                    detail: String::new(),
                    question: Some(Question {
                        options,
                        status: QuestionStatus::Pending,
                        answer_id: None,
                        native: Some(native),
                    }),
                });
            }
            data.run.phase = Phase::Waiting;
        }
        "question_closed" => {
            let request_id = field(&event, "request_id")?;
            for entry in &mut data.entries {
                if let Some(question) = &mut entry.question
                    && question
                        .native
                        .as_ref()
                        .is_some_and(|native| native.request_id == request_id)
                    && question.status == QuestionStatus::Pending
                {
                    question.status = QuestionStatus::Inactive;
                }
            }
            if data.pending_questions() == 0 && data.run.phase == Phase::Waiting {
                data.run.phase = Phase::Working;
            }
        }
        "completed" => {
            let pending = event["keep_questions"] == true && data.pending_questions() > 0;
            data.run.phase = if pending {
                Phase::Waiting
            } else {
                Phase::Ready
            };
            data.run.accepts_input = !pending;
            data.run.detail = match event["status"].as_str() {
                Some("completed") => String::new(),
                Some("interrupted") => "Turn interrupted. You can send another message.".into(),
                _ => format!(
                    "Turn failed: {}",
                    event["detail"].as_str().unwrap_or("unknown provider error")
                ),
            };
            for entry in &mut data.entries {
                if entry.kind == "stream" {
                    entry.kind = "progress".into();
                }
                if let Some(question) = &mut entry.question
                    && question.status == QuestionStatus::Pending
                    && !pending
                {
                    question.status = QuestionStatus::Inactive;
                }
            }
        }
        "working" => {
            data.run.phase = Phase::Working;
            data.run.accepts_input = false;
            data.run.detail.clear();
        }
        "notice" => data.run.detail = field(&event, "message")?.into(),
        other => bail!("Unsupported adapter event: {other}"),
    }
    Ok(())
}
