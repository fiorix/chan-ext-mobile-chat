//! The bridges' [`Host`] over [`AppState`]: how a chat bound to a conversation
//! reads it and writes to it. Every bridge shares it, so they all see the same
//! conversation and none can create a tenant.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::{Context, Result};
use bridge_core::command::REPLY_NO_AGENT;
use bridge_core::host::{
    ConversationView, EntryView, Host, QuestionStatus, QuestionView, Resolved, SendRequest,
};
use tokio::sync::broadcast;

use crate::AppState;
use crate::model::{Conversation, Delivery, Entry, Phase, QuestionStatus as ModelQuestionStatus};

impl Host for AppState {
    fn resolve<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
    ) -> Pin<Box<dyn Future<Output = Resolved> + Send + 'a>> {
        Box::pin(async move {
            let (tenant, chat) = {
                let tenants = self.tenants.lock().expect("tenants lock");
                let Some(tenant) = tenants.get(owner) else {
                    return Resolved::NotLoaded;
                };
                let Ok(chat) = tenant.get(conversation) else {
                    return Resolved::Missing;
                };
                (Arc::clone(tenant), chat)
            };
            let data = chat.data();
            if !tenant.runtime.active.load(Ordering::Acquire)
                || data.run.phase.ended()
                || data.run.phase == Phase::Stopping
            {
                return Resolved::Stopped;
            }
            Resolved::Found(ConversationView {
                title: data.title.clone(),
                phase: phase_label(&data.run.phase),
                queue_depth: data
                    .entries
                    .iter()
                    .filter(|entry| entry.role == "user" && entry.delivery != Some(Delivery::Read))
                    .count(),
                pending_questions: data.pending_questions(),
                streaming: data.entries.iter().any(|entry| entry.kind == "stream"),
                entries: data
                    .entries
                    .iter()
                    // A streamed entry is mutable. Do not advance the outbound
                    // watermark beyond it until the provider commits its text.
                    .take_while(|entry| entry.kind != "stream")
                    .map(|entry| entry_view(&data, entry))
                    .collect(),
            })
        })
    }

    fn send<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
        send: SendRequest,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let chat = {
                let tenants = self.tenants.lock().expect("tenants lock");
                // Never create a tenant from a bridge: a binding whose tenant
                // was never loaded is the same honest "no agent running" the
                // bridge auto-replies for a stopped agent.
                let tenant = tenants.get(owner).with_context(|| REPLY_NO_AGENT)?;
                tenant.get(conversation)?
            };
            // Chat::send enforces the (id, fingerprint) idempotency receipts,
            // so bridge retries dedupe exactly like control-socket retries.
            chat.send(
                send.id,
                send.fingerprint,
                send.body,
                send.question,
                send.cancel,
            )
            .await?;
            Ok(())
        })
    }

    fn subscribe<'a>(
        &'a self,
        owner: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>> {
        Box::pin(async move {
            self.tenants
                .lock()
                .expect("tenants lock")
                .get(owner)
                .map(|tenant| tenant.updates.subscribe())
        })
    }
}

/// Human-readable run phase for status replies, the words the UI shows:
/// `Booting`, `Running`, `Waiting`, ...
fn phase_label(phase: &Phase) -> String {
    match phase {
        Phase::Starting | Phase::Connecting => "Booting",
        Phase::Ready | Phase::Working => "Running",
        Phase::Waiting => "Waiting",
        Phase::Stopping => "Stopping",
        Phase::Stopped => "Stopped",
        Phase::Failed => "Failed",
    }
    .to_string()
}

pub(crate) fn entry_view(data: &Conversation, entry: &Entry) -> EntryView {
    let approval = entry.question.as_ref().is_some_and(|question| {
        question
            .native
            .as_ref()
            .is_some_and(|native| native.approval)
    });
    EntryView {
        id: entry.id.clone(),
        kind: if approval {
            "reply".into()
        } else {
            entry.kind.clone()
        },
        body: if approval {
            format!(
                "{}\n\nOpen Mobile Chat to approve or deny this request.",
                entry.body
            )
        } else {
            entry.body.clone()
        },
        role: entry.role.clone(),
        agent_name: data.agent.name.clone(),
        question: entry
            .question
            .as_ref()
            .filter(|_| !approval)
            .map(|question| QuestionView {
                options: question.options.clone(),
                status: question_status(&question.status),
            }),
    }
}

fn question_status(status: &ModelQuestionStatus) -> QuestionStatus {
    match status {
        ModelQuestionStatus::Pending => QuestionStatus::Pending,
        ModelQuestionStatus::Answered => QuestionStatus::Answered,
        // A stopped run deactivates its pending questions; the bridge has no
        // Inactive, and Cancelled is the honest "will never be answered".
        ModelQuestionStatus::Cancelled | ModelQuestionStatus::Inactive => QuestionStatus::Cancelled,
    }
}

/// A loaded tenant with one conversation, for the bridges' tests.
#[cfg(test)]
pub(crate) mod testing {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use bridge_core::host::SendRequest;

    use crate::control::Cs;
    use crate::helper::{Operation, Request};
    use crate::model::digest;
    use crate::{AppState, BrowserContext, Tenant, owner_key};

    pub(crate) struct Fixture {
        pub _dir: tempfile::TempDir,
        pub state: Arc<AppState>,
        pub tenant: Arc<Tenant>,
        pub chat: Arc<crate::session::Chat>,
        pub owner: String,
    }

    pub(crate) async fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState {
            token: "token".into(),
            config: toml::from_str(
                "[agent.claude]\ntransport = 'terminal'\n[agent.codex]\ntransport = 'terminal'\n",
            )
            .unwrap(),
            cs: Arc::new(Cs::for_test(dir.path().join("cs"))),
            store: crate::store::Store::new(dir.path().join("data")).unwrap(),
            address: "127.0.0.1:1234".parse().unwrap(),
            executable: PathBuf::from("/helper"),
            tenants: Mutex::new(HashMap::new()),
            #[cfg(feature = "whatsapp")]
            whatsapp: std::sync::OnceLock::new(),
            #[cfg(feature = "telegram")]
            telegram: std::sync::OnceLock::new(),
        });
        let tenant = state
            .tenant("scope".into(), Some("workspace".into()))
            .await
            .unwrap();
        let chat = tenant
            .create(
                "conversation".into(),
                "create".into(),
                "codex".into(),
                "Fix the build".into(),
                None,
                BrowserContext {
                    window_id: Some("window".into()),
                    tab_id: None,
                    pane_id: None,
                },
            )
            .await
            .unwrap();
        let owner = owner_key("scope", Some("workspace"));
        assert_eq!(owner, tenant.runtime.owner);
        Fixture {
            _dir: dir,
            state,
            tenant,
            chat,
            owner,
        }
    }

    pub(crate) fn send_request(id: &str, body: &str) -> SendRequest {
        SendRequest {
            id: id.to_string(),
            fingerprint: digest(body.as_bytes()),
            body: body.to_string(),
            question: None,
            cancel: false,
        }
    }

    pub(crate) async fn ask_question(chat: &Arc<crate::session::Chat>) {
        let token = chat.data().run.token;
        chat.agent(
            token.clone(),
            Request {
                id: "ready".into(),
                action: Operation::Ready,
            },
        )
        .await
        .unwrap();
        let message = chat.data().entries[0].id.clone();
        chat.agent(
            token.clone(),
            Request {
                id: "read".into(),
                action: Operation::Read {
                    message: message.clone(),
                },
            },
        )
        .await
        .unwrap();
        chat.agent(
            token,
            Request {
                id: "ask".into(),
                action: Operation::Ask {
                    to: message,
                    body: "Where should we run this?".into(),
                    options: vec!["Local".into(), "Remote".into()],
                },
            },
        )
        .await
        .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::model::digest;

    #[tokio::test]
    async fn resolve_reports_title_phase_queue_and_pending_counts() {
        let fixture = fixture().await;
        let Resolved::Found(view) = fixture.state.resolve(&fixture.owner, "conversation").await
        else {
            panic!("a loaded conversation must resolve");
        };
        assert_eq!(view.title, "Fix the build");
        assert_eq!(view.phase, "Booting", "a fresh run is starting");
        assert_eq!(view.queue_depth, 1, "the opening user entry is unread");
        assert_eq!(view.pending_questions, 0);
        assert_eq!(view.entries.len(), 1);
        assert_eq!(view.entries[0].role, "user");
        assert_eq!(view.entries[0].kind, "message");
        assert_eq!(view.entries[0].agent_name, "codex");

        ask_question(&fixture.chat).await;
        let Resolved::Found(view) = fixture.state.resolve(&fixture.owner, "conversation").await
        else {
            panic!("a waiting conversation must resolve");
        };
        assert_eq!(view.phase, "Waiting");
        assert_eq!(view.queue_depth, 0, "the user entry was read");
        assert_eq!(view.pending_questions, 1);
        let question = view
            .entries
            .iter()
            .find(|entry| entry.kind == "question")
            .expect("a question entry");
        assert_eq!(question.agent_name, "codex");
        let question = question.question.as_ref().expect("the question payload");
        assert_eq!(question.options, ["Local", "Remote"]);
        assert_eq!(question.status, QuestionStatus::Pending);
    }

    #[tokio::test]
    async fn resolve_distinguishes_not_loaded_missing_and_stopped() {
        let fixture = fixture().await;
        assert_eq!(
            fixture.state.resolve("never-loaded", "conversation").await,
            Resolved::NotLoaded
        );
        assert_eq!(
            fixture.state.resolve(&fixture.owner, "unknown").await,
            Resolved::Missing
        );
        fixture
            .chat
            .stop("stop-1".into(), "stop".into())
            .await
            .expect_err("the fake cs cannot confirm the close");
        assert_eq!(
            fixture.state.resolve(&fixture.owner, "conversation").await,
            Resolved::Stopped
        );
    }

    #[tokio::test]
    async fn send_records_entries_and_dedupes_idempotency_pairs() {
        let fixture = fixture().await;
        let entries = || fixture.chat.data().entries.len();
        let before = entries();

        let send = send_request("wa-1", "fix it");
        fixture
            .state
            .send(&fixture.owner, "conversation", send.clone())
            .await
            .unwrap();
        assert_eq!(entries(), before + 1);

        // The same (id, fingerprint) pair is a silent retry: the recorded
        // receipt returns and no new entry appears.
        fixture
            .state
            .send(&fixture.owner, "conversation", send.clone())
            .await
            .unwrap();
        assert_eq!(entries(), before + 1);

        // The same id with different content is rejected.
        let mismatched = SendRequest {
            fingerprint: digest(b"other"),
            ..send.clone()
        };
        fixture
            .state
            .send(&fixture.owner, "conversation", mismatched)
            .await
            .expect_err("a reused id with new content must fail");
        assert_eq!(entries(), before + 1);
    }

    #[tokio::test]
    async fn send_to_a_never_loaded_tenant_is_a_no_agent_error() {
        let fixture = fixture().await;
        let error = fixture
            .state
            .send("never-loaded", "conversation", send_request("wa-1", "hi"))
            .await
            .expect_err("a missing tenant must not be created");
        assert_eq!(format!("{error:#}"), REPLY_NO_AGENT);
    }

    #[tokio::test]
    async fn subscribe_fires_on_tenant_updates() {
        let fixture = fixture().await;
        assert!(fixture.state.subscribe("never-loaded").await.is_none());
        let mut updates = fixture
            .state
            .subscribe(&fixture.owner)
            .await
            .expect("a loaded tenant has a channel");
        fixture.tenant.updates.send(()).unwrap();
        updates
            .recv()
            .await
            .expect("the subscription observes the tenant update");
    }

    #[test]
    fn inactive_questions_map_to_cancelled() {
        assert_eq!(
            question_status(&ModelQuestionStatus::Inactive),
            QuestionStatus::Cancelled
        );
        assert_eq!(
            question_status(&ModelQuestionStatus::Answered),
            QuestionStatus::Answered
        );
    }
}
