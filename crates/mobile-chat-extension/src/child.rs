//! The one way this program starts other programs.

use std::ffi::OsStr;

/// Where a Telegram bot token may come from. Whoever holds the token controls
/// the bot, so no child gets it, in any build: agents run other people's text.
pub(crate) const TELEGRAM_TOKEN_ENV: &str = "MOBILE_CHAT_TELEGRAM_TOKEN";

/// A command that does not inherit the bot token. `clippy.toml` refuses any
/// other way to make one.
#[allow(clippy::disallowed_methods)]
pub(crate) fn command(program: impl AsRef<OsStr>) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(program);
    command.env_remove(TELEGRAM_TOKEN_ENV);
    command
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    const CAPTURE: &str = "MOBILE_CHAT_TEST_CAPTURE";

    #[cfg(feature = "telegram")]
    #[test]
    fn the_bridge_reads_the_variable_that_is_removed() {
        assert_eq!(TELEGRAM_TOKEN_ENV, telegram_bridge::token::TOKEN_ENV);
    }

    /// Setting a variable is unsafe, so this test runs itself again with the
    /// token set, and every program the extension starts replaced by a script
    /// that saves its environment.
    #[tokio::test]
    #[allow(clippy::disallowed_methods)]
    async fn no_child_inherits_the_token() {
        if let Some(dir) = std::env::var_os(CAPTURE) {
            assert!(std::env::var_os(TELEGRAM_TOKEN_ENV).is_some());
            return start_every_child(Path::new(&dir)).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let script = |name: &str| {
            let path = dir.path().join(name);
            let body = format!("#!/bin/sh\nenv > \"${CAPTURE}/{name}.env\"\n");
            std::fs::write(&path, body).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
            path
        };
        script("cs");
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child::tests::no_child_inherits_the_token"])
            .env(CAPTURE, dir.path())
            .env(TELEGRAM_TOKEN_ENV, "123456:SECRET")
            .env("SHELL", script("shell"))
            .env("MOBILE_CHAT_NODE", script("node"))
            .env("MOBILE_CHAT_ADAPTER", script("adapter"))
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        for child in ["cs", "shell", "node"] {
            let env = std::fs::read_to_string(dir.path().join(format!("{child}.env"))).unwrap();
            assert!(env.contains(CAPTURE), "{child} was not started with ours");
            assert!(!env.contains("SECRET"), "{child}: {env}");
            assert!(!env.contains(TELEGRAM_TOKEN_ENV), "{child}: {env}");
        }
    }

    async fn start_every_child(dir: &Path) {
        let cs = crate::control::Cs::for_test(dir.join("cs"));
        cs.set_test_socket("window", dir.join("socket")).await;
        assert!(cs.run("window", ["pane", "list"]).await.unwrap().ok());
        crate::session::preflight("agent").await.unwrap();
        let runtime = crate::session::Runtime {
            active: AtomicBool::new(true),
            config: crate::config::Config::default(),
            cs: Arc::new(cs),
            store: crate::store::Store::new(dir.join("data")).unwrap(),
            owner: "owner".into(),
            scope: "scope".into(),
            address: "127.0.0.1:1".parse().unwrap(),
            executable: "/helper".into(),
        };
        let mut adapter = crate::structured::spawn(&runtime, dir).unwrap();
        assert!(adapter.child.wait().await.unwrap().success());
    }
}
