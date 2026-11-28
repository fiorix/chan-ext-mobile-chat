//! `mobile-chat-extension whatsapp`: read-only commands that attach to the
//! running extension through its private socket under the bridge root.

use std::path::Path;

use anyhow::Result;
use clap::{Args, Subcommand};

use crate::config::{self, Config};

#[derive(Debug, Args)]
pub(crate) struct WhatsappCli {
    #[command(subcommand)]
    action: Action,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// Follow the connection state and every message the linked device sees.
    Watch {
        /// Only this chat, by exact jid or part of its name.
        #[arg(long)]
        chat: Option<String>,
        /// Print line-delimited JSON instead of formatted text.
        #[arg(long)]
        json: bool,
        /// Retained events to show before following.
        #[arg(long, value_name = "N", default_value_t = 20)]
        history: usize,
        /// Resume after this sequence number, instead of --history.
        #[arg(long, value_name = "SEQ")]
        after: Option<u64>,
        /// The boot id printed with that position. A different one means the
        /// extension restarted, so the position is reported as lost.
        #[arg(long, value_name = "ID", requires = "after")]
        boot: Option<i64>,
    },
    /// Print the bridge's state, counters, and any blocked chat.
    Status {
        /// Print the JSON status frame.
        #[arg(long)]
        json: bool,
    },
}

/// Run a command. Reads the config only to find the bridge root, the same way
/// the server does.
pub(crate) async fn run(config_path: Option<&Path>, command: WhatsappCli) -> Result<()> {
    let path = config_path.map_or_else(config::default_config_path, Path::to_path_buf);
    let config = Config::load(&path)?;
    let root = config.whatsapp.resolved_root();
    run_at(&root, config.whatsapp.enabled, command.action).await
}

#[cfg(unix)]
async fn run_at(root: &Path, enabled: bool, action: Action) -> Result<()> {
    use whatsapp_bridge::watch;

    let stream = watch::connect(root, enabled).await?;
    let mut out = tokio::io::stdout();
    match action {
        Action::Status { json } => watch::status(stream, &mut out, json).await,
        Action::Watch {
            chat,
            json,
            history,
            after,
            boot,
        } => {
            let options = watch::WatchOptions {
                chat,
                json,
                history,
                after,
                boot,
            };
            let hangup = output_hangup();
            let ended = tokio::select! {
                result = watch::stream(stream, &mut out, &options) => result,
                _ = tokio::signal::ctrl_c() => Ok(()),
                () = hangup => Ok(()),
            };
            // Exit here rather than through the runtime, whose shutdown would
            // wait for a stdout write stuck on a reader that stopped reading.
            match ended {
                Ok(()) => std::process::exit(0),
                Err(error) => {
                    eprintln!("Error: {error:#}");
                    std::process::exit(1);
                }
            }
        }
    }
}

/// Resolves once whoever reads our stdout has gone. On an idle bridge there is
/// nothing to write, so a write error would never reveal it. Never resolves
/// for an output that cannot report this, such as a regular file.
#[cfg(any(target_os = "linux", target_os = "android"))]
async fn output_hangup() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    // A plain thread: the process exits without waiting for it.
    std::thread::spawn(move || {
        if wait_for_hangup(std::io::stdout()) {
            let _ = tx.send(());
        } else {
            std::mem::forget(tx);
        }
    });
    let _ = rx.await;
}

/// Never resolves. Only Linux is known to report POLLHUP for a pipe whose
/// reader closed; Darwin, for one, leaves the poll blocked. Without it, `watch`
/// notices a departed reader by EPIPE on its next write.
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
async fn output_hangup() {
    std::future::pending().await
}

/// Block until `output` reports POLLERR or POLLHUP; `false` if it cannot.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn wait_for_hangup(output: impl std::os::fd::AsFd) -> bool {
    use rustix::event::{PollFd, PollFlags, poll};
    use rustix::io::Errno;
    // No events requested: errors and hangups are always reported.
    let mut fds = [PollFd::new(&output, PollFlags::empty())];
    loop {
        match poll(&mut fds, None) {
            Ok(_) => return fds[0].revents().intersects(PollFlags::ERR | PollFlags::HUP),
            Err(Errno::INTR) => {}
            Err(_) => return false,
        }
    }
}

#[cfg(not(unix))]
async fn run_at(_root: &Path, _enabled: bool, _action: Action) -> Result<()> {
    anyhow::bail!("whatsapp commands need a Unix socket and are not available on this platform.")
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Debug, Parser)]
    struct Harness {
        #[command(subcommand)]
        action: Action,
    }

    #[test]
    fn watch_arguments_parse_with_defaults() {
        let parsed = Harness::parse_from(["x", "watch"]);
        let Action::Watch {
            chat,
            json,
            history,
            ..
        } = parsed.action
        else {
            panic!("a watch command");
        };
        assert_eq!((chat, json, history), (None, false, 20));

        let parsed =
            Harness::parse_from(["x", "watch", "--chat", "Family", "--json", "--history", "5"]);
        let Action::Watch {
            chat,
            json,
            history,
            ..
        } = parsed.action
        else {
            panic!("a watch command");
        };
        assert_eq!((chat.as_deref(), json, history), (Some("Family"), true, 5));
    }

    #[test]
    fn resuming_takes_a_position_and_its_boot() {
        let parsed = Harness::parse_from(["x", "watch", "--after", "42", "--boot", "7"]);
        let Action::Watch { after, boot, .. } = parsed.action else {
            panic!("a watch command");
        };
        assert_eq!((after, boot), (Some(42), Some(7)));
        assert!(Harness::try_parse_from(["x", "watch", "--boot", "7"]).is_err());
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_closed_reader_is_a_hangup() {
        let (reader, writer) = std::io::pipe().unwrap();
        let waiting = std::thread::spawn(move || wait_for_hangup(writer));
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(!waiting.is_finished(), "an open reader is no hangup");
        drop(reader);
        assert!(waiting.join().unwrap());
    }

    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    #[tokio::test]
    async fn the_hangup_watcher_is_off_elsewhere() {
        let waited =
            tokio::time::timeout(std::time::Duration::from_millis(20), output_hangup()).await;
        assert!(waited.is_err(), "no hangup without a known poll behavior");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_missing_extension_is_a_clear_error() {
        let dir = tempfile::tempdir().unwrap();
        let action = Action::Status { json: false };
        let error = run_at(dir.path(), true, action).await.unwrap_err();
        assert!(
            error.to_string().contains("No running extension"),
            "{error}"
        );
    }
}
