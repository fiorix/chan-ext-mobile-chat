//! Window-scoped Chan operations through the installed `cs` client.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::Mutex;

/// `cs` exits 69 (sysexits `EX_UNAVAILABLE`) when a matched target was a shell
/// session that received no submit chord.
pub const EXIT_SUBMIT_REFUSED: i32 = 69;

/// One finished `cs` invocation.
#[derive(Debug, Clone)]
pub struct CsOutput {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl CsOutput {
    pub fn ok(&self) -> bool {
        self.code == 0
    }

    /// The most useful line to show a human: `cs` reports errors on stderr and
    /// structured results on stdout.
    pub fn message(&self) -> String {
        let stderr = self.stderr.trim();
        if !stderr.is_empty() {
            return stderr.to_string();
        }
        self.stdout.trim().to_string()
    }
}

/// A located `cs` binary plus the per-window socket cache.
pub struct Cs {
    binary: PathBuf,
    sockets: Mutex<HashMap<String, PathBuf>>,
}

pub(crate) struct AgentContext {
    pub workspace: PathBuf,
    pub env: BTreeMap<String, String>,
}

impl Cs {
    /// Locate `cs`: an explicit `$MOBILE_CHAT_CS`, then `$PATH`, then a sibling
    /// of this executable (an install that ships both side by side).
    pub fn locate() -> Result<Arc<Self>> {
        let binary = locate_binary().context(
            "cannot find the `cs` binary; put it on PATH or set $MOBILE_CHAT_CS to its path",
        )?;
        Ok(Arc::new(Self {
            binary,
            sockets: Mutex::new(HashMap::new()),
        }))
    }

    pub fn binary(&self) -> &Path {
        &self.binary
    }

    /// Ask the server selected by the window probe, never the browser, for cwd.
    #[cfg(unix)]
    pub(crate) async fn agent_context(&self, window: &str) -> Result<AgentContext> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let socket = self.socket_for(window).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = tokio::net::UnixStream::connect(&socket).await?;
            stream.write_all(b"{\"type\":\"identify\"}\n").await?;
            let mut line = String::new();
            BufReader::new(stream.take(65536)).read_line(&mut line).await?;
            let reply: serde_json::Value = serde_json::from_str(&line)?;
            if reply["status"] != "ok" { anyhow::bail!("Chan could not identify the workspace"); }
            let identity: serde_json::Value = serde_json::from_str(reply["message"].as_str().context("Missing Chan identity")?)?;
            let root = PathBuf::from(identity["workspace_root"].as_str().context("This Chan server does not identify its workspace directory. Upgrade Chan to use structured sessions.")?);
            if !root.is_absolute() || !root.is_dir() { anyhow::bail!("Chan returned an unavailable workspace directory"); }
            let mut env = BTreeMap::from([
                ("CHAN".into(), "1".into()),
                ("CHAN_CONTROL_SOCKET".into(), socket.to_str().context("Chan socket path is not UTF-8")?.into()),
                ("CHAN_WINDOW_ID".into(), window.into()),
                ("CHAN_WORKSPACE_PATH".into(), root.to_str().context("Workspace path is not UTF-8")?.into()),
                ("CHAN_WORKSPACE_NAME".into(), root.file_name().unwrap_or_default().to_string_lossy().into_owned()),
                ("CHAN_HOME".into(), crate::config::chan_home().to_string_lossy().into_owned()),
            ]);
            if let Some(library) = identity["library_id"].as_str() {
                env.insert("CHAN_LIBRARY_ID".into(), library.into());
            }
            // Desktop launchers may locate cs beside the extension rather than on PATH.
            let mut paths = vec![self.binary.parent().context("cs directory")?.to_path_buf()];
            if let Ok(binary) = self.binary.canonicalize() && let Some(parent) = binary.parent() { paths.push(parent.to_path_buf()); }
            paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()));
            env.insert("PATH".into(), std::env::join_paths(paths)?.into_string().map_err(|_| anyhow::anyhow!("Agent PATH is not UTF-8"))?);
            Ok(AgentContext { workspace: root, env })
        }).await.context("Chan workspace lookup timed out")?
    }

    #[cfg(not(unix))]
    pub(crate) async fn agent_context(&self, _window: &str) -> Result<AgentContext> {
        anyhow::bail!(
            "Structured sessions currently require Unix; configure transport = 'terminal'."
        )
    }

    pub(crate) async fn workspace(&self, window: &str) -> Result<PathBuf> {
        Ok(self.agent_context(window).await?.workspace)
    }

    /// A driver pointed at an arbitrary path, for tests that never run it.
    #[cfg(test)]
    pub fn for_test(binary: PathBuf) -> Self {
        Self {
            binary,
            sockets: Mutex::new(HashMap::new()),
        }
    }

    #[cfg(all(test, unix))]
    pub async fn set_test_socket(&self, window: &str, socket: PathBuf) {
        self.sockets.lock().await.insert(window.into(), socket);
    }

    /// Run `cs` against the control socket serving `window_id`.
    pub async fn run<I, S>(&self, window_id: &str, args: I) -> Result<CsOutput>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let socket = self.socket_for(window_id).await?;
        let output = self.run_on(&socket, window_id, args).await?;
        // A socket that stopped answering means the server behind it exited
        // (a devserver restart mints a new one). Drop the cache so the next
        // call rediscovers rather than failing forever.
        if !output.ok() && output.stderr.contains("no longer running") {
            self.sockets.lock().await.remove(window_id);
        }
        Ok(output)
    }

    async fn run_on<I, S>(&self, socket: &Path, window_id: &str, args: I) -> Result<CsOutput>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut command = tokio::process::Command::new(&self.binary);
        command
            .args(args)
            .env("CHAN_CONTROL_SOCKET", socket)
            .env("CHAN_WINDOW_ID", window_id)
            .env_remove("CHAN_WORKSPACE_PATH")
            .env_remove("CHAN_TAB_NAME")
            .env_remove("CHAN_TAB_GROUP")
            .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(15), command.output())
            .await
            .context("cs did not acknowledge the operation within 15 seconds")?
            .with_context(|| format!("running {}", self.binary.display()))?;
        Ok(CsOutput {
            code: output.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }

    pub(crate) async fn write(
        &self,
        window: &str,
        handle: &str,
        chord: &str,
        text: &str,
    ) -> Result<()> {
        if text.len() > 4096 {
            anyhow::bail!("Internal prompt exceeds Chan's 4096-byte write limit.");
        }
        let out = self
            .run(
                window,
                [
                    "terminal",
                    "write",
                    "--tab-name",
                    handle,
                    &format!("--submit={chord}"),
                    text,
                ],
            )
            .await?;
        if out.code == EXIT_SUBMIT_REFUSED || !out.ok() {
            anyhow::bail!("{}", out.message());
        }
        Ok(())
    }

    pub(crate) async fn pane(&self, window: &str, requested: Option<&str>) -> Result<String> {
        let out = self.run(window, ["pane", "list", "--json"]).await?;
        if !out.ok() {
            anyhow::bail!("{}", out.message());
        }
        let layout: serde_json::Value = serde_json::from_str(&out.stdout)?;
        let target = requested
            .or_else(|| layout["activePaneId"].as_str())
            .context("Chan did not identify an active pane")?;
        if !layout["panes"]
            .as_array()
            .is_some_and(|panes| panes.iter().any(|pane| pane["id"] == target))
        {
            anyhow::bail!("This chat's pane is no longer available.");
        }
        Ok(target.to_string())
    }

    /// Settle (and cache) the control socket that serves `window_id`.
    async fn socket_for(&self, window_id: &str) -> Result<PathBuf> {
        if let Some(cached) = self.sockets.lock().await.get(window_id) {
            return Ok(cached.clone());
        }
        for candidate in socket_candidates() {
            let probe = self
                .run_on(&candidate, window_id, ["pane", "list", "--json"])
                .await?;
            if probe.ok() {
                self.sockets
                    .lock()
                    .await
                    .insert(window_id.to_string(), candidate.clone());
                return Ok(candidate);
            }
        }
        anyhow::bail!(
            "no chan control socket serves window {window_id}; \
             is this window still connected?"
        )
    }
}

fn locate_binary() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("MOBILE_CHAT_CS")
        && !explicit.trim().is_empty()
    {
        let path = PathBuf::from(explicit.trim());
        if path.is_file() {
            return Some(path);
        }
    }
    if let Ok(path) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join(cs_file_name());
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    let sibling = std::env::current_exe().ok()?.parent()?.join(cs_file_name());
    sibling.is_file().then_some(sibling)
}

fn cs_file_name() -> &'static str {
    if cfg!(windows) { "cs.exe" } else { "cs" }
}

/// Control-socket candidates, best first: sockets named for our parent pid,
/// then stable-named devserver sockets, then anything else that looks like a
/// chan control socket. Dead entries cost only a failed connect.
fn socket_candidates() -> Vec<PathBuf> {
    socket_candidates_in(socket_dirs(), parent_pid())
}

fn socket_candidates_in(dirs: Vec<PathBuf>, parent: Option<u32>) -> Vec<PathBuf> {
    let mut pid_named = Vec::new();
    let mut stable = Vec::new();
    let mut rest = Vec::new();
    let mut seen: Vec<PathBuf> = Vec::new();

    for dir in dirs {
        if seen.contains(&dir) {
            continue;
        }
        seen.push(dir.clone());
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(rank) = socket_rank(name, parent) else {
                continue;
            };
            let path = entry.path();
            match rank {
                Rank::ParentPid => pid_named.push(path),
                Rank::Stable => stable.push(path),
                Rank::Other => rest.push(path),
            }
        }
    }

    pid_named.sort();
    stable.sort();
    rest.sort();
    pid_named.extend(stable);
    pid_named.extend(rest);
    pid_named
}

/// How promising a candidate is, best first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rank {
    /// Named for the pid of our parent, which is the serving chan-server.
    ParentPid,
    /// A stable-named devserver socket, which carries no pid to match on.
    Stable,
    /// Some other chan server's socket. Still worth probing, just last.
    Other,
}

/// The part of a chan control socket's file name after the prefix, or `None`
/// when the name is not one.
///
/// The `.sock` suffix is a unix convention. The same socket on Windows is a
/// named pipe under `\\.\pipe\` with no extension at all, which is the rule
/// `chan ps` applies. That directory lists every named pipe on the machine, so
/// the check still has to be exact: a name carrying some other extension is
/// somebody else's pipe, not ours.
fn socket_tail(name: &str) -> Option<&str> {
    let tail = name.strip_prefix("chan-control-")?;
    let tail = match tail.strip_suffix(".sock") {
        Some(stripped) => stripped,
        // An extension-less name is a Windows pipe; on unix it is not ours.
        None if cfg!(windows) => tail,
        None => return None,
    };
    (!tail.is_empty() && !tail.contains('.')).then_some(tail)
}

/// Rank one directory entry, or `None` when it is not a chan control socket.
fn socket_rank(name: &str, parent: Option<u32>) -> Option<Rank> {
    let tail = socket_tail(name)?;
    Some(match parent {
        Some(pid) if tail.starts_with(&format!("{pid}-")) => Rank::ParentPid,
        _ if tail.starts_with('s') => Rank::Stable,
        _ => Rank::Other,
    })
}

/// Where chan keeps its control sockets: a named pipe directory on Windows, a
/// runtime or temp directory on unix.
fn socket_dirs() -> Vec<PathBuf> {
    if cfg!(windows) {
        return vec![PathBuf::from(r"\\.\pipe\")];
    }
    let mut dirs = Vec::new();
    if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR")
        && !runtime.trim().is_empty()
    {
        dirs.push(PathBuf::from(runtime));
    }
    // Chan uses a private per-user fallback when XDG_RUNTIME_DIR is absent
    // or unsafe. Keep the flat locations for older Chan installations.
    #[cfg(unix)]
    dirs.push(private_socket_dir(Path::new("/tmp")));
    dirs.push(std::env::temp_dir());
    dirs.push(PathBuf::from("/tmp"));
    dirs
}

#[cfg(unix)]
fn private_socket_dir(root: &Path) -> PathBuf {
    root.join(format!(
        "chan-control-{}",
        rustix::process::geteuid().as_raw()
    ))
}

/// Our parent is the serving `chan-server`, so its pid narrows the candidate
/// list. `None` only costs ordering: every candidate is still probed, and the
/// one that answers for our window is the right one either way.
#[cfg(unix)]
fn parent_pid() -> Option<u32> {
    Some(std::os::unix::process::parent_id())
}

#[cfg(not(unix))]
fn parent_pid() -> Option<u32> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn agent_context_uses_the_selected_servers_identity() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let directory = tempfile::tempdir().unwrap();
        let cs = Cs::for_test(std::env::current_exe().unwrap());
        for window in ["window-a", "window-b"] {
            let root = directory.path().join(window);
            std::fs::create_dir(&root).unwrap();
            let socket = directory.path().join(format!("{window}.sock"));
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            cs.set_test_socket(window, socket.clone()).await;
            let identity = serde_json::json!({"workspace_root":root, "library_id":window});
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&line).unwrap()["type"],
                    "identify"
                );
                let response = serde_json::json!({"status":"ok", "message":identity.to_string()});
                stream
                    .get_mut()
                    .write_all(format!("{response}\n").as_bytes())
                    .await
                    .unwrap();
            });
            let context = cs.agent_context(window).await.unwrap();
            server.await.unwrap();
            assert_eq!(context.workspace, root);
            assert_eq!(context.env["CHAN_CONTROL_SOCKET"], socket.to_str().unwrap());
            assert_eq!(context.env["CHAN_WINDOW_ID"], window);
            assert_eq!(context.env["CHAN_LIBRARY_ID"], window);
            assert_eq!(context.env["CHAN_WORKSPACE_PATH"], root.to_str().unwrap());
            assert!(!context.env.contains_key("CHAN_SESSION_ID"));
            assert!(!context.env.contains_key("CHAN_TUNNEL_TOKEN"));
        }
    }

    #[test]
    fn stderr_wins_over_stdout_when_reporting_a_failure() {
        let out = CsOutput {
            code: 1,
            stdout: "queued".into(),
            stderr: "  no live terminal session matched  ".into(),
        };
        assert_eq!(out.message(), "no live terminal session matched");
        assert!(!out.ok());
    }

    #[test]
    fn a_clean_run_reports_its_stdout() {
        let out = CsOutput {
            code: 0,
            stdout: "queued at position 1\n".into(),
            stderr: String::new(),
        };
        assert_eq!(out.message(), "queued at position 1");
        assert!(out.ok());
    }

    #[test]
    fn candidates_prefer_our_parents_socket_and_skip_unrelated_names() {
        let parent = Some(4242);
        assert_eq!(
            socket_rank("chan-control-4242-deadbeef.sock", parent),
            Some(Rank::ParentPid),
            "our parent's socket is tried first"
        );
        assert_eq!(
            socket_rank("chan-control-s0123456789abcdef.sock", parent),
            Some(Rank::Stable),
            "a stable devserver socket carries no pid, so it is a fallback"
        );
        assert_eq!(
            socket_rank("chan-control-99999999-cafe.sock", parent),
            Some(Rank::Other),
            "another server's socket is still probed, just last"
        );
        for unrelated in ["not-a-chan-socket", "chan-control-broken.txt", "sshd.pipe"] {
            assert_eq!(socket_rank(unrelated, parent), None, "{unrelated}");
        }
    }

    #[test]
    fn without_a_parent_pid_every_socket_is_still_a_candidate() {
        // Windows has no portable parent pid. Losing it costs ordering, never
        // reachability: the probe settles which socket serves our window.
        assert_eq!(
            socket_rank("chan-control-4242-deadbeef.sock", None),
            Some(Rank::Other)
        );
        assert_eq!(
            socket_rank("chan-control-s0123456789abcdef.sock", None),
            Some(Rank::Stable)
        );
    }

    #[test]
    fn socket_dirs_point_at_the_platforms_control_socket_home() {
        let dirs = socket_dirs();
        assert!(!dirs.is_empty());
        if cfg!(windows) {
            assert_eq!(
                dirs,
                vec![PathBuf::from(r"\\.\pipe\")],
                "chan's Windows control sockets are named pipes"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn discovers_sockets_in_chans_private_fallback_directory() {
        use std::os::unix::{fs::MetadataExt, net::UnixListener};

        // macOS's default temporary directory can exceed sockaddr_un's limit.
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let uid = root.path().metadata().unwrap().uid();
        let private = root.path().join(format!("chan-control-{uid}"));
        std::fs::create_dir(&private).unwrap();
        let socket = private.join("chan-control-s0123456789abcdef.sock");
        let _listener = UnixListener::bind(&socket).unwrap();

        assert!(socket_candidates_in(vec![root.path().to_path_buf()], None).is_empty());
        assert_eq!(
            socket_candidates_in(vec![private_socket_dir(root.path())], None),
            vec![socket]
        );
        assert!(socket_dirs().contains(&PathBuf::from(format!("/tmp/chan-control-{uid}"))));
    }

    #[test]
    fn socket_names_are_recognized_with_the_platforms_suffix_rule() {
        // A unix socket carries `.sock`; the same pipe on Windows has no
        // extension, which is the rule `chan ps` applies.
        assert_eq!(socket_tail("chan-control-42-abc.sock"), Some("42-abc"));
        assert_eq!(socket_tail("not-a-chan-socket"), None);
        assert_eq!(
            socket_tail("chan-control-42-abc"),
            cfg!(windows).then_some("42-abc"),
            "an extension-less name is a pipe on Windows and noise on unix"
        );
        // `\\.\pipe\` lists every named pipe on the machine, so a name with
        // some other extension must be rejected on Windows too.
        for foreign in [
            "chan-control-broken.txt",
            "chan-control-42-abc.log",
            "chan-control-.sock",
            "chan-control-",
        ] {
            assert_eq!(socket_tail(foreign), None, "{foreign}");
        }
    }
}
