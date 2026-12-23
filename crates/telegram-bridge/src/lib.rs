//! The Telegram bridge: one bot whose private chats and groups drive Mobile
//! Chat conversations through [`bridge_core`].
//!
//! The agents behind the bridge run with permission checks bypassed, so access
//! control is default deny and lives in one place, [`settings`]: only an
//! allowlisted numeric user id, in a chat that was enabled, is ever acted on.
//!
//! | Module | Responsibility |
//! |---|---|
//! | [`bot`] | Lifecycle, status, and the operator's actions |
//! | [`token`] | Loading the bot token |
//! | [`settings`] | The settings document and who may command |
//! | [`enroll`] | One-time enrollment codes |
//! | [`transport`] | Names, rendering, question buttons |
//! | [`api`] | Bot API client and poller |
//! | [`telegram_text`] | Markdown to Telegram HTML |

pub mod api;
pub mod bot;
pub mod enroll;
mod names;
mod outbound;
mod route_in;
mod seen;
pub mod settings;
pub mod telegram_text;
#[cfg(test)]
mod testing;
pub mod token;
pub mod transport;

pub use bot::{AllowedUserInfo, Bot, BotConfig, ChatInfo, EnrollmentLink, Status};
pub use token::load_token;
pub use transport::Telegram;
