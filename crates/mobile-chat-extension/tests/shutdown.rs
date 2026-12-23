//! Ending the real process while the Telegram bridge runs. The bridge has no
//! token here, so it connects to nothing.
#![cfg(all(unix, feature = "telegram"))]

use std::io::{BufRead, BufReader};
use std::process::Stdio;
use std::time::{Duration, Instant};

#[test]
#[allow(clippy::disallowed_methods)]
fn asking_the_process_to_end_stops_the_bridge_and_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("mobile-chat.toml");
    std::fs::write(&config, "[telegram]\nenabled = true\n").unwrap();
    for signal in [rustix::process::Signal::TERM, rustix::process::Signal::INT] {
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_mobile-chat-extension"))
            .arg("--config")
            .arg(&config)
            .env("CHAN_HOME", dir.path())
            .env("MOBILE_CHAT_CS", &config)
            .env_remove("MOBILE_CHAT_TELEGRAM_TOKEN")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert!(line.starts_with("CHAN_EXTENSION_V1="), "{line}");
        assert!(dir.path().join("mobile-chat/telegram/lock").exists());

        // The handler is installed just after the handshake is printed.
        std::thread::sleep(Duration::from_millis(300));
        let asked = Instant::now();
        rustix::process::kill_process(rustix::process::Pid::from_child(&child), signal).unwrap();
        let status = child.wait().unwrap();
        assert_eq!(status.code(), Some(0), "{signal:?}: {status}");
        assert!(asked.elapsed() < Duration::from_secs(2), "{signal:?}");
    }
}
