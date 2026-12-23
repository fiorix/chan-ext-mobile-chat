//! Transport-neutral core of the Mobile Chat bridges.
//!
//! A bridge connects chats on a messaging service to Mobile Chat
//! conversations. This crate owns everything that does not depend on which
//! service that is, above all the delivery rules in [`route_out`], so there is
//! one copy of them. A transport crate implements [`transport::Transport`] and
//! [`sink::Sink`], keeps its own settings document behind
//! [`settings::SettingsDoc`], and handles its own inbound traffic and access
//! control.
//!
//! | Module | Responsibility |
//! |---|---|
//! | [`transport`] | What a transport supplies statically: names, settings document, rendering |
//! | [`sink`] | Sending: the `Sink` seam and send failure classification |
//! | [`host`] | The `Host` seam over Mobile Chat conversations |
//! | [`route_out`] | Per-conversation forwarder, entry diffing, retries, delivery reporting |
//! | [`settings`] | Bindings and forward cursors, atomic load/save, live reload |
//! | [`store`] | Chat directories, `meta.json`, JSONL append, rotation |
//! | [`answer`] | Which question, if any, a message from a chat answers |
//! | [`replies`] | Bounded retries for direct replies, off the router |
//! | [`command`] | `/agent` grammar, command age, auto-reply debounce |
//! | [`root`] | Data directory creation and its process lock |
//! | [`ids`] | Message ids and content fingerprints |

pub mod answer;
pub mod command;
pub mod host;
pub mod ids;
pub mod replies;
pub mod root;
pub mod route_out;
pub mod settings;
pub mod sink;
pub mod store;
#[cfg(test)]
mod testing;
pub mod transport;
