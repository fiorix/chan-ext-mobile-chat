//! The Telegram bridge integration: starting and stopping the bot with the
//! process, the frames pushed to control sockets, and the control-socket
//! actions (`telegram_*`).
//!
//! There is one bot per process, so its people and chats are the same on every
//! control socket. Conversations are not: a chat is bound to an
//! `(owner, conversation)` pair whose owner is the authenticated tenant of the
//! socket, and a socket learns only that a chat is bound elsewhere, not to
//! what.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use bridge_core::host::Host;
use serde_json::{Value, json};
use telegram_bridge::enroll::CODE_LIFETIME_SECS;
use telegram_bridge::token::TOKEN_FILE;
use telegram_bridge::{Bot, BotConfig, ChatInfo, Status};
use tokio::sync::{Mutex, watch};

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
    /// Held while a link is made or ended, so that a link and its id stay
    /// together.
    changing: Mutex<()>,
    /// Names the live enrollment link without being a secret, so every socket
    /// can tell whether a link it shows is still the live one. Changed only
    /// with `changing` held.
    enrollment: watch::Sender<Option<String>>,
    /// Held while a binding is changed from here, so that a take-over undoes
    /// the binding it was checked against.
    binding: Mutex<()>,
    /// Keeps [`binding_id`](Self::binding_id) opaque.
    secret: String,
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
            changing: Mutex::default(),
            enrollment: watch::Sender::default(),
            binding: Mutex::default(),
            secret: crate::model::new_id(),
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
    /// `enrollment_id`, the live link's id if there is one, and `token_file`
    /// and `platform`, for the instructions on storing a token.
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
        payload["enrollment_id"] = json!(*self.enrollment.borrow());
        payload["token_file"] = json!(self.token_file.display().to_string());
        payload["platform"] = json!(std::env::consts::FAMILY);
        payload
    }

    /// What to push to one control socket.
    pub(crate) fn feed(self: &Arc<Self>) -> Feed {
        Feed {
            status: self.bot.subscribe(),
            changes: self.bot.changes(),
            enrollment: self.enrollment.subscribe(),
            telegram: Arc::clone(self),
        }
    }

    /// `telegram_enroll`: the link goes to whoever asked and nowhere else. Its
    /// lifetime is relative because a browser's clock can be off.
    pub(crate) async fn enroll(self: &Arc<Self>) -> Result<Value> {
        let _changing = self.changing.lock().await;
        let changes = self.bot.changes();
        let issued = async {
            let link = self.bot.new_enrollment_link().await?;
            // Read after the link exists: whoever used the one before it must
            // not look like they used this one.
            anyhow::Ok((link, people(&self.bot.users().await?)))
        };
        let (link, before) = match issued.await {
            Ok(issued) => issued,
            Err(error) => {
                self.drop_link().await;
                return Err(error);
            }
        };
        let id = crate::model::new_id();
        self.enrollment.send_replace(Some(id.clone()));
        tokio::spawn(Arc::clone(self).watch_link(id.clone(), before, changes));
        Ok(json!({
            "url": link.url,
            "enrollment_id": id,
            "expires_in": CODE_LIFETIME_SECS,
        }))
    }

    /// `telegram_cancel_enroll`: only the link with this id, so a panel cannot
    /// end one it is not showing.
    pub(crate) async fn cancel_enroll(&self, id: &str) -> Result<Value> {
        Ok(json!({"cancelled": self.end_link(id).await}))
    }

    /// End the link if it is still the live one. Returns whether that is what
    /// stopped it from working.
    async fn end_link(&self, id: &str) -> bool {
        let _changing = self.changing.lock().await;
        let live = self.enrollment.borrow().as_deref() == Some(id);
        live && self.drop_link().await
    }

    /// Leaves neither a code nor an id. Call with `changing` held.
    async fn drop_link(&self) -> bool {
        // An error means the bot is not running, which ended the code.
        let ended = self.bot.cancel_enrollment().await.unwrap_or(false);
        self.enrollment.send_replace(None);
        ended
    }

    /// Clear a link's id once the link is used, expires, or ends with the bot.
    ///
    /// The bot does not say which link someone used. A person saved late could
    /// have used the one before, so this ends the code as well: a link may have
    /// to be made again, but never works without being shown as live.
    async fn watch_link(
        self: Arc<Self>,
        id: String,
        before: HashSet<(i64, i64)>,
        changes: Option<watch::Receiver<u64>>,
    ) {
        let mut current = self.enrollment.subscribe();
        let mut status = self.bot.subscribe();
        let replaced = async {
            let _ = current.wait_for(|now| now.as_ref() != Some(&id)).await;
        };
        let stopped = async {
            let over = |status: &Status| {
                matches!(
                    status,
                    Status::Stopped
                        | Status::Error {
                            retrying: false,
                            ..
                        }
                )
            };
            let _ = status.wait_for(over).await;
        };
        let used = async {
            let Some(mut changes) = changes else { return };
            while changes.changed().await.is_ok() {
                if let Ok(users) = self.bot.users().await
                    && !people(&users).is_subset(&before)
                {
                    return;
                }
            }
        };
        tokio::select! {
            () = replaced => return,
            () = stopped => {}
            () = used => {}
            () = tokio::time::sleep(Duration::from_secs(CODE_LIFETIME_SECS.unsigned_abs())) => {}
        }
        self.end_link(&id).await;
    }

    pub(crate) async fn users(&self) -> Result<Value> {
        Ok(json!({"users": self.bot.users().await?}))
    }

    pub(crate) async fn remove_user(&self, user_id: i64) -> Result<Value> {
        self.bot.remove_user(user_id).await?;
        self.users().await
    }

    /// `telegram_chats`: every chat, with the bound conversation only when it
    /// belongs to the asking tenant. For another tenant's there is
    /// `binding_id`, to name in a `take_over`.
    pub(crate) async fn chats(&self, tenant: &Tenant) -> Result<Value> {
        let mut chats = Vec::new();
        for chat in self.bot.chats().await? {
            let ours = chat.owner.as_deref() == Some(tenant.runtime.owner.as_str());
            let elsewhere = chat.conversation.is_some() && !ours;
            let binding_id = elsewhere.then(|| self.binding_id(&chat));
            let mut chat = json!(chat);
            if let Some(fields) = chat.as_object_mut() {
                fields.remove("owner");
                if elsewhere {
                    fields.insert("conversation".into(), Value::Null);
                }
                fields.insert("bound_elsewhere".into(), json!(elsewhere));
                fields.insert("binding_id".into(), json!(binding_id));
            }
            chats.push(chat);
        }
        Ok(json!({"chats": chats}))
    }

    /// Names a chat's binding without telling whose it is or to what.
    fn binding_id(&self, chat: &ChatInfo) -> String {
        let bound = json!([self.secret, chat.id, chat.owner, chat.conversation]);
        crate::model::digest(bound.to_string().as_bytes())
    }

    /// Undo another workspace's binding if it is still the one the operator
    /// confirmed. Any other stays, and refuses the change that follows. Call
    /// with `binding` held until that change is made.
    async fn take_over(&self, chat_id: i64, seen: Option<&str>) -> Result<()> {
        let Some(seen) = seen else { return Ok(()) };
        let chats = self.bot.chats().await?;
        let Some(chat) = chats
            .iter()
            .find(|chat| chat.id == chat_id && self.binding_id(chat) == seen)
        else {
            return Ok(());
        };
        match &chat.owner {
            Some(owner) => self.bot.unbind_chat_unless_taken(chat_id, owner).await,
            // Written into the settings by hand; it belongs to nobody.
            None => self.bot.unbind_chat(chat_id).await,
        }
    }

    /// `telegram_set_chat`: disabling also unbinds, which like the other
    /// changes to a binding is refused for another workspace's unless
    /// `take_over` names it.
    pub(crate) async fn set_chat(
        &self,
        tenant: &Tenant,
        chat_id: i64,
        enabled: bool,
        take_over: Option<&str>,
    ) -> Result<Value> {
        if enabled {
            self.bot.set_chat_enabled(chat_id, true).await?;
        } else {
            let _binding = self.binding.lock().await;
            self.take_over(chat_id, take_over).await?;
            let owner = &tenant.runtime.owner;
            self.bot.disable_chat_unless_taken(chat_id, owner).await?;
        }
        Ok(json!({"chat_id": chat_id, "enabled": enabled}))
    }

    /// `telegram_bind`: the conversation must be the tenant's own, and the
    /// recorded owner is the tenant's, which a request cannot name.
    pub(crate) async fn bind(
        &self,
        tenant: &Tenant,
        chat_id: i64,
        conversation: &str,
        take_over: Option<&str>,
    ) -> Result<Value> {
        tenant.get(conversation)?;
        let _binding = self.binding.lock().await;
        self.take_over(chat_id, take_over).await?;
        self.bot
            .bind_chat_unless_taken(chat_id, &tenant.runtime.owner, conversation)
            .await?;
        Ok(json!({"chat_id": chat_id, "conversation": conversation}))
    }

    pub(crate) async fn unbind(
        &self,
        tenant: &Tenant,
        chat_id: i64,
        take_over: Option<&str>,
    ) -> Result<Value> {
        let _binding = self.binding.lock().await;
        self.take_over(chat_id, take_over).await?;
        let owner = &tenant.runtime.owner;
        self.bot.unbind_chat_unless_taken(chat_id, owner).await?;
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

/// Each person with when they were enrolled, since someone already listed can
/// use a link too.
fn people(users: &[telegram_bridge::AllowedUserInfo]) -> HashSet<(i64, i64)> {
    users.iter().map(|user| (user.id, user.added)).collect()
}

/// One control socket's view of the bot: status frames, and a bare
/// `telegram_changed` when the people or chats should be read again.
pub(crate) struct Feed {
    telegram: Arc<Telegram>,
    status: watch::Receiver<Status>,
    changes: Option<watch::Receiver<u64>>,
    enrollment: watch::Receiver<Option<String>>,
}

impl Feed {
    /// The status now, which [`next`](Self::next) then does not repeat.
    pub(crate) fn current(&mut self) -> Value {
        self.enrollment.mark_unchanged();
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
            Ok(()) = self.enrollment.changed() => self.current(),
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
