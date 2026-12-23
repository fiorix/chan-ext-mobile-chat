//! The Telegram bridge integration: starting and stopping the bot with the
//! process, the frames pushed to control sockets, and the control-socket
//! actions (`telegram_*`).
//!
//! There is one bot per process, so its people and chats are the same on every
//! control socket. Conversations are not: a chat is bound to an
//! `(owner, conversation)` pair whose owner is the authenticated tenant of the
//! socket, and a socket learns only that a chat is bound elsewhere, not to
//! what.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use bridge_core::host::Host;
use serde_json::{Value, json};
use telegram_bridge::enroll::CODE_LIFETIME_SECS;
use telegram_bridge::token::TOKEN_FILE;
use telegram_bridge::{Bot, BotConfig, Status};
use tokio::sync::watch;

use crate::{AppState, Tenant};

/// How long the bot may take to stop. Chan kills an extension two seconds
/// after asking it to end.
const STOP_GRACE: Duration = Duration::from_millis(1500);

pub(crate) struct Telegram {
    bot: Bot,
    /// Where the panel tells people to put the token.
    token_file: PathBuf,
    /// Why the bot could not start; `bot` is then a disabled stand-in.
    failure: Option<String>,
}

impl Telegram {
    /// Start the bot, or if it cannot start, something that says why.
    pub(crate) fn start(state: &Arc<AppState>) -> Arc<Self> {
        let config = &state.config.telegram;
        let bot_config = BotConfig {
            enabled: config.enabled,
            log_max_bytes: config.log_max_bytes,
            log_keep: config.log_keep,
            reply_progress: config.reply_progress,
            command_max_age_secs: config.command_max_age_secs,
            ..BotConfig::default()
        };
        Self::start_with(state, bot_config, Bot::launch)
    }

    fn start_with(
        state: &Arc<AppState>,
        config: BotConfig,
        launch: impl Fn(BotConfig, &std::path::Path, Arc<dyn Host>) -> Result<Bot>,
    ) -> Arc<Self> {
        let root = state.config.telegram.resolved_root();
        let (bot, failure) = match launch(config, &root, state.clone()) {
            Ok(bot) => (bot, None),
            Err(error) => {
                let detail = format!("{error:#}");
                eprintln!("mobile-chat: telegram could not start: {detail}");
                // The default configuration is disabled, which cannot fail.
                let bot = Bot::start(BotConfig::default(), &root, None, state.clone())
                    .expect("a disabled bot touches nothing");
                (bot, Some(detail))
            }
        };
        Arc::new(Telegram {
            bot,
            token_file: root.join(TOKEN_FILE),
            failure,
        })
    }

    /// Wait until the process is asked to end, stop the bot, and exit. A bot
    /// that is turned off leaves signals to do what they do by default.
    pub(crate) async fn stop_with_process(self: Arc<Self>) {
        if self.bot.changes().is_none() || end_requested().await.is_err() {
            return;
        }
        let _ = tokio::time::timeout(STOP_GRACE, self.bot.shutdown()).await;
        // Not through `main`, where the runtime would wait for blocking work.
        std::process::exit(0);
    }

    /// The `telegram_status` payload: the bot's own status, plus
    /// `manageable`, whether its people and chats can be listed and changed,
    /// and `token_file`.
    pub(crate) fn status(&self) -> Value {
        self.payload(&self.bot.status())
    }

    fn payload(&self, status: &Status) -> Value {
        let failed;
        let status = match &self.failure {
            Some(detail) => {
                failed = Status::Error {
                    detail: detail.clone(),
                    retrying: false,
                };
                &failed
            }
            None => status,
        };
        let mut payload = json!(status);
        payload["type"] = json!("telegram_status");
        payload["manageable"] = json!(self.bot.changes().is_some());
        payload["token_file"] = json!(self.token_file.display().to_string());
        payload
    }

    /// What to push to one control socket.
    pub(crate) fn feed(self: &Arc<Self>) -> Feed {
        Feed {
            status: self.bot.subscribe(),
            changes: self.bot.changes(),
            telegram: Arc::clone(self),
        }
    }

    /// `telegram_enroll`: the link goes to whoever asked and nowhere else. Its
    /// lifetime is relative because a browser's clock can be off.
    pub(crate) async fn enroll(&self) -> Result<Value> {
        let link = self.bot.new_enrollment_link().await?;
        Ok(json!({"url": link.url, "expires_in": CODE_LIFETIME_SECS}))
    }

    pub(crate) async fn cancel_enroll(&self) -> Result<Value> {
        Ok(json!({"cancelled": self.bot.cancel_enrollment().await?}))
    }

    pub(crate) async fn users(&self) -> Result<Value> {
        Ok(json!({"users": self.bot.users().await?}))
    }

    pub(crate) async fn remove_user(&self, user_id: i64) -> Result<Value> {
        self.bot.remove_user(user_id).await?;
        self.users().await
    }

    /// `telegram_chats`: every chat, with the bound conversation only when it
    /// belongs to the asking tenant.
    pub(crate) async fn chats(&self, tenant: &Tenant) -> Result<Value> {
        let mut chats = Vec::new();
        for chat in self.bot.chats().await? {
            let ours = chat.owner.as_deref() == Some(tenant.runtime.owner.as_str());
            let elsewhere = chat.conversation.is_some() && !ours;
            let mut chat = json!(chat);
            if let Some(fields) = chat.as_object_mut() {
                fields.remove("owner");
                if elsewhere {
                    fields.insert("conversation".into(), Value::Null);
                }
                fields.insert("bound_elsewhere".into(), json!(elsewhere));
            }
            chats.push(chat);
        }
        Ok(json!({"chats": chats}))
    }

    pub(crate) async fn set_chat(&self, chat_id: i64, enabled: bool) -> Result<Value> {
        self.bot.set_chat_enabled(chat_id, enabled).await?;
        Ok(json!({"chat_id": chat_id, "enabled": enabled}))
    }

    /// `telegram_bind`: the conversation must be the tenant's own, and the
    /// recorded owner is the tenant's, which a request cannot name.
    pub(crate) async fn bind(
        &self,
        tenant: &Tenant,
        chat_id: i64,
        conversation: &str,
    ) -> Result<Value> {
        tenant.get(conversation)?;
        self.bot
            .bind_chat(chat_id, &tenant.runtime.owner, conversation)
            .await?;
        Ok(json!({"chat_id": chat_id, "conversation": conversation}))
    }

    pub(crate) async fn unbind(&self, chat_id: i64) -> Result<Value> {
        self.bot.unbind_chat(chat_id).await?;
        Ok(json!({"chat_id": chat_id, "conversation": null}))
    }

    /// `telegram_acknowledge_bot`: the id says which bot the operator was
    /// looking at, so a late request cannot accept another one.
    pub(crate) async fn acknowledge_bot(&self, bot_id: i64) -> Result<Value> {
        if self.status()["bot_id"] != bot_id {
            bail!("That is not the connected bot. Check the panel and try again.");
        }
        self.bot.acknowledge_bot_change().await?;
        Ok(self.status())
    }
}

/// One control socket's view of the bot: status frames, and a bare
/// `telegram_changed` when the people or chats should be read again.
pub(crate) struct Feed {
    telegram: Arc<Telegram>,
    status: watch::Receiver<Status>,
    changes: Option<watch::Receiver<u64>>,
}

impl Feed {
    /// The status now, which [`next`](Self::next) then does not repeat.
    pub(crate) fn current(&mut self) -> Value {
        let status = self.status.borrow_and_update().clone();
        self.telegram.payload(&status)
    }

    /// The next frame. Losing a race in `select!` loses nothing.
    pub(crate) async fn next(&mut self) -> Value {
        let changed = async {
            match &mut self.changes {
                Some(changes) => changes.changed().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            Ok(()) = self.status.changed() => self.current(),
            Ok(()) = changed => json!({"type": "telegram_changed"}),
            else => std::future::pending().await,
        }
    }
}

/// Resolves when the process is asked to end; an error if it cannot tell.
#[cfg(unix)]
async fn end_requested() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    Ok(())
}

#[cfg(not(unix))]
async fn end_requested() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
#[path = "telegram_tests.rs"]
mod tests;
