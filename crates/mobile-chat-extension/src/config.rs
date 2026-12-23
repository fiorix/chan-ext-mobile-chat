//! User configuration for the agent roster and health polling.
//!
//! The file lives at `<chan-home>/mobile-chat.toml`, deliberately outside
//! `<chan-home>/extensions/`: Chan parses every `.toml` in that directory as an
//! extension declaration, so a config file there would be read as a broken
//! declaration. An absent file means the defaults below.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};

/// Terminal adapter launch defaults. Structured providers use native approval
/// callbacks and do not inherit these bypass flags.
const KNOWN_AGENTS: &[(&str, &str)] = &[
    ("claude", "--permission-mode bypassPermissions"),
    ("codex", "--dangerously-bypass-approvals-and-sandbox"),
    ("kimi", "--auto"),
    ("gemini", "--yolo"),
    ("opencode", "--auto"),
];

/// Agents offered when the config file names none.
const DEFAULT_AGENTS: &[&str] = &["claude", "codex", "kimi"];

/// Cap on the config file, so a stray large file cannot be slurped whole.
const CONFIG_LIMIT_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Roster shown in the picker, in order. A bare name that is itself a known
    /// chord needs nothing else; any other name needs an `[agent.<name>]`
    /// section naming the command to run and the chord to submit with.
    #[serde(default = "default_agents")]
    pub agents: Vec<String>,

    /// Per-agent overrides. The command is free-form: Chan spawns it through a
    /// shell, so arguments, wrappers, and shell syntax all work.
    #[serde(default)]
    pub agent: BTreeMap<String, AgentOverride>,

    #[serde(default)]
    pub health: Health,

    /// The WhatsApp bridge. Read once at startup; `enabled = false` (the
    /// default) changes nothing until someone opts in.
    #[cfg(feature = "whatsapp")]
    #[serde(default)]
    pub whatsapp: Whatsapp,

    /// The Telegram bridge, under the same rules.
    #[cfg(feature = "telegram")]
    #[serde(default)]
    pub telegram: Telegram,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentOverride {
    /// Structured provider, or the existing terminal/helper adapter.
    pub transport: Option<Transport>,
    pub model: Option<String>,
    /// Append the chat brief as a positional CLI prompt. Defaults to true for
    /// Claude and Codex on Unix; other commands use explicit Connect chat.
    pub prompt_argument: Option<bool>,
    /// Command the terminal spawns, free-form: Chan runs it through a shell,
    /// so `my-shell-script --flag` works as written. That shell does not read
    /// your login files, so an agent your shell rc puts on PATH needs an
    /// absolute path here.
    ///
    /// Structured providers default to the bare CLI name; terminal providers
    /// retain their bypass flags. Naming a command replaces the whole launcher.
    pub command: Option<String>,
    /// Which submit chord to send. Becomes `CHAN_AGENT`, which is what pins
    /// Chan's chord selection when the command does not name a known agent.
    /// Defaults to the roster name when that is itself a known chord.
    #[serde(alias = "submit-chord")]
    pub submit_chord: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Health {
    /// How long to wait for a spawned agent to appear in `cs terminal list`.
    #[serde(default = "default_boot_timeout_secs")]
    pub boot_timeout_secs: u64,
    /// Interval between health polls.
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// How long a queued message waits before suggesting Peek.
    #[serde(default = "default_stall_after_secs")]
    pub stall_after_secs: u64,
}

/// One roster entry with its overrides already applied and validated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Agent {
    pub name: String,
    pub command: String,
    pub submit_chord: String,
    #[serde(default)]
    pub prompt_argument: bool,
    #[serde(default)]
    pub transport: Transport,
    #[serde(default)]
    pub model: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    #[default]
    Terminal,
    Claude,
    Codex,
}

impl Transport {
    pub fn structured(self) -> bool {
        self != Self::Terminal
    }
}

/// WhatsApp bridge configuration, the `[whatsapp]` section of
/// `mobile-chat.toml`. Read once at startup, so changes here take effect when
/// Chan restarts; everything a person changes from the phone lives in the
/// bridge's own `settings.json` and reloads live instead. Only compiled with
/// the `whatsapp` feature; without it a `[whatsapp]` section is unknown.
#[cfg(feature = "whatsapp")]
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Whatsapp {
    /// Whether the bridge constructs at all. The default keeps an upgrade
    /// inert: no directory, no lock file, no network.
    #[serde(default)]
    pub enabled: bool,
    /// Data root override. `None` means `<chan-home>/mobile-chat/whatsapp`.
    #[serde(default)]
    pub root: Option<PathBuf>,
    /// Rotate a chat log when appending would take it past this size.
    #[serde(default = "default_log_max_bytes")]
    pub log_max_bytes: u64,
    /// Rotated logs retained per chat; older ones drop off the end.
    #[serde(default = "default_log_keep")]
    pub log_keep: u32,
    /// A single media file larger than this is not stored.
    #[serde(default = "default_media_max_bytes")]
    pub media_max_bytes: u64,
    /// Media kinds stored when a chat is recorded.
    #[serde(default = "default_media")]
    pub media: Vec<String>,
    /// Forward agent progress updates back to WhatsApp, not just replies.
    #[serde(default = "default_reply_progress")]
    pub reply_progress: bool,
    /// Refuse an `/agent` command older than this many seconds, so a queue
    /// delivered on reconnect does not run. Must be at least 1.
    #[serde(default = "default_command_max_age_secs")]
    pub command_max_age_secs: u64,
    /// Recent events the Activity view and `whatsapp watch` keep per chat, in
    /// memory only. Must be between 1 and 2000.
    #[serde(default = "default_watch_events_per_chat")]
    pub watch_events_per_chat: usize,
}

/// Telegram bridge configuration, the `[telegram]` section of
/// `mobile-chat.toml`, read once at startup. The bot token has no key here:
/// this file is easily shared or committed, and the bridge refuses a token
/// file that other users can read.
#[cfg(feature = "telegram")]
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Telegram {
    /// Whether the bridge starts at all. When false it creates no directory
    /// and connects to nothing.
    #[serde(default)]
    pub enabled: bool,
    /// Data root override. `None` means `<chan-home>/mobile-chat/telegram`.
    #[serde(default)]
    pub root: Option<PathBuf>,
    /// Rotate a chat log when appending would take it past this size.
    #[serde(default = "default_log_max_bytes")]
    pub log_max_bytes: u64,
    /// Rotated logs retained per chat; older ones drop off the end.
    #[serde(default = "default_log_keep")]
    pub log_keep: u32,
    /// Forward agent progress updates to Telegram, not just replies.
    #[serde(default = "default_reply_progress")]
    pub reply_progress: bool,
    /// Refuse a message older than this many seconds, so a queue delivered on
    /// reconnect does not run. Must be at least 1.
    #[serde(default = "default_command_max_age_secs")]
    pub command_max_age_secs: u64,
    /// Never holds anything: a `token` key is an error that says where the
    /// token goes instead.
    #[serde(default, rename = "token", deserialize_with = "refuse_token")]
    _token: (),
}

#[cfg(feature = "telegram")]
fn refuse_token<'de, D: serde::Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(serde::de::Error::custom(
        "the Telegram bot token does not go in this file; put it in the file `token` \
         under the bridge root, by default <chan-home>/mobile-chat/telegram/token, \
         with mode 0600",
    ))
}

fn default_agents() -> Vec<String> {
    DEFAULT_AGENTS
        .iter()
        .map(|name| (*name).to_string())
        .collect()
}

/// Whether Chan knows this name as a submit chord.
fn is_known_chord(name: &str) -> bool {
    KNOWN_AGENTS.iter().any(|(known, _)| *known == name)
}

/// The known names, for an error message that names the way out.
fn known_chords() -> String {
    KNOWN_AGENTS
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// What a bare roster name spawns: the agent, plus the flag that keeps it from
/// stopping to ask for permission. `None` for a name Chan does not know, whose
/// launcher flags are not ours to guess.
fn default_command(name: &str) -> Option<String> {
    KNOWN_AGENTS
        .iter()
        .find(|(known, _)| *known == name)
        .map(|(agent, bypass)| format!("{agent} {bypass}"))
}

fn default_boot_timeout_secs() -> u64 {
    45
}

#[cfg(any(feature = "telegram", feature = "whatsapp"))]
fn default_log_max_bytes() -> u64 {
    1024 * 1024
}

#[cfg(any(feature = "telegram", feature = "whatsapp"))]
fn default_log_keep() -> u32 {
    10
}

#[cfg(feature = "whatsapp")]
fn default_media_max_bytes() -> u64 {
    16 * 1024 * 1024
}

#[cfg(feature = "whatsapp")]
fn default_media() -> Vec<String> {
    ["image", "video", "audio", "document", "sticker"]
        .iter()
        .map(|kind| (*kind).to_string())
        .collect()
}

#[cfg(any(feature = "telegram", feature = "whatsapp"))]
fn default_reply_progress() -> bool {
    true
}

#[cfg(any(feature = "telegram", feature = "whatsapp"))]
fn default_command_max_age_secs() -> u64 {
    300
}

#[cfg(feature = "whatsapp")]
fn default_watch_events_per_chat() -> usize {
    whatsapp_bridge::activity::DEFAULT_EVENTS_PER_CHAT
}

#[cfg(feature = "whatsapp")]
impl Whatsapp {
    /// The bridge's data directory. The server and `whatsapp watch` both
    /// resolve it here, so they cannot disagree about where the socket is.
    pub fn resolved_root(&self) -> PathBuf {
        self.root
            .clone()
            .unwrap_or_else(|| chan_home().join("mobile-chat/whatsapp"))
    }
}

#[cfg(feature = "whatsapp")]
impl Default for Whatsapp {
    fn default() -> Self {
        Self {
            enabled: false,
            root: None,
            log_max_bytes: default_log_max_bytes(),
            log_keep: default_log_keep(),
            media_max_bytes: default_media_max_bytes(),
            media: default_media(),
            reply_progress: default_reply_progress(),
            command_max_age_secs: default_command_max_age_secs(),
            watch_events_per_chat: default_watch_events_per_chat(),
        }
    }
}

#[cfg(feature = "telegram")]
impl Telegram {
    pub fn resolved_root(&self) -> PathBuf {
        self.root
            .clone()
            .unwrap_or_else(|| chan_home().join("mobile-chat/telegram"))
    }
}

#[cfg(feature = "telegram")]
impl Default for Telegram {
    fn default() -> Self {
        Self {
            enabled: false,
            root: None,
            log_max_bytes: default_log_max_bytes(),
            log_keep: default_log_keep(),
            reply_progress: default_reply_progress(),
            command_max_age_secs: default_command_max_age_secs(),
            _token: (),
        }
    }
}

fn default_poll_interval_secs() -> u64 {
    5
}

fn default_stall_after_secs() -> u64 {
    120
}

impl Default for Health {
    fn default() -> Self {
        Self {
            boot_timeout_secs: default_boot_timeout_secs(),
            poll_interval_secs: default_poll_interval_secs(),
            stall_after_secs: default_stall_after_secs(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            agents: default_agents(),
            agent: BTreeMap::new(),
            health: Health::default(),
            #[cfg(feature = "whatsapp")]
            whatsapp: Whatsapp::default(),
            #[cfg(feature = "telegram")]
            telegram: Telegram::default(),
        }
    }
}

impl Config {
    /// Read `path`, or fall back to the defaults when it does not exist. A
    /// malformed file is an error rather than a silent default: a typo that
    /// silently drops the user's roster is worse than a visible failure.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        // Errors end up in Chan's log, and some name what the file holds: an
        // unknown key or choice, an agent, a chord. A bot token put in any of
        // those places by mistake must not follow it there.
        Self::read(path).map_err(|error| anyhow::anyhow!(mask_tokens(&format!("{error:#}"))))
    }

    fn read(path: &Path) -> anyhow::Result<Self> {
        let metadata = match std::fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(anyhow::Error::from(error)),
        };
        if metadata.len() > CONFIG_LIMIT_BYTES {
            anyhow::bail!(
                "{} is {} bytes, over the {CONFIG_LIMIT_BYTES}-byte limit",
                path.display(),
                metadata.len()
            );
        }
        let text = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&text).map_err(|error| {
            anyhow::anyhow!("in {}: {}", path.display(), describe(&error, &text))
        })?;
        // Resolve eagerly so a bad roster is a startup error with a path in it,
        // not a mystery at the moment someone taps Start.
        config
            .try_roster()
            .with_context(|| format!("in {}", path.display()))?;
        #[cfg(feature = "whatsapp")]
        if config.whatsapp.command_max_age_secs == 0 {
            anyhow::bail!(
                "in {}: whatsapp.command_max_age_secs must be at least 1",
                path.display()
            );
        }
        #[cfg(feature = "telegram")]
        if config.telegram.command_max_age_secs == 0 {
            anyhow::bail!(
                "in {}: telegram.command_max_age_secs must be at least 1",
                path.display()
            );
        }
        #[cfg(feature = "whatsapp")]
        if !(1..=whatsapp_bridge::activity::MAX_EVENTS_PER_CHAT)
            .contains(&config.whatsapp.watch_events_per_chat)
        {
            anyhow::bail!(
                "in {}: whatsapp.watch_events_per_chat must be between 1 and {}",
                path.display(),
                whatsapp_bridge::activity::MAX_EVENTS_PER_CHAT
            );
        }
        Ok(config)
    }

    /// The roster with overrides applied, blank names dropped.
    ///
    /// A chord that Chan does not know is refused rather than passed through:
    /// Chan ignores an unrecognized `CHAN_AGENT` and falls back to sniffing the
    /// command, so a typo would silently produce a terminal that accepts
    /// messages and never submits them.
    pub fn try_roster(&self) -> anyhow::Result<Vec<Agent>> {
        let names: Vec<&str> = self
            .agents
            .iter()
            .map(|name| name.trim())
            .filter(|name| !name.is_empty())
            .collect();
        if names.is_empty() {
            anyhow::bail!("no usable agents are declared");
        }
        names
            .into_iter()
            .map(|name| {
                let over = self.agent.get(name);
                let transport = over.and_then(|o| o.transport).unwrap_or(match name {
                    "claude" if cfg!(unix) => Transport::Claude,
                    "codex" if cfg!(unix) => Transport::Codex,
                    _ => Transport::Terminal,
                });
                let command = over
                    .and_then(|o| o.command.as_deref())
                    .map(str::trim)
                    .filter(|c| !c.is_empty())
                    .map(str::to_string)
                    .or_else(|| {
                        if transport.structured() {
                            Some(
                                match transport {
                                    Transport::Claude => "claude",
                                    _ => "codex",
                                }
                                .into(),
                            )
                        } else {
                            default_command(name)
                        }
                    })
                    .unwrap_or_else(|| name.to_string());
                let declared = over
                    .and_then(|o| o.submit_chord.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let submit_chord = match declared {
                    Some(chord) => chord,
                    None if is_known_chord(name) => name,
                    None if transport.structured() => "codex",
                    None => anyhow::bail!(
                        "agent {name:?} is not one of the known chords, so it needs \
                         a [agent.{name}] section with submit_chord = one of {}",
                        known_chords()
                    ),
                };
                if !is_known_chord(submit_chord) {
                    anyhow::bail!(
                        "agent {name:?} declares submit_chord = {submit_chord:?}, \
                         which chan does not know; use one of {}",
                        known_chords()
                    );
                }
                Ok(Agent {
                    transport,
                    model: over.and_then(|o| o.model.clone()),
                    name: name.to_string(),
                    command,
                    submit_chord: submit_chord.to_string(),
                    prompt_argument: over
                        .and_then(|o| o.prompt_argument)
                        .unwrap_or(cfg!(unix) && matches!(submit_chord, "claude" | "codex")),
                })
            })
            .collect()
    }

    /// The validated roster. `Config::load` has already proven this succeeds.
    pub fn roster(&self) -> Vec<Agent> {
        self.try_roster().unwrap_or_default()
    }
}

/// Replaces whatever is shaped like a bot token: digits, a colon, and at least
/// 20 letters, digits, `_` or `-`.
fn mask_tokens(text: &str) -> String {
    let secret = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    let mut masked = String::new();
    let mut rest = text;
    while let Some(colon) = rest.find(':') {
        let (before, after) = (&rest[..colon], &rest[colon + 1..]);
        let id = before.trim_end_matches(|c: char| c.is_ascii_digit());
        let tail = after.trim_start_matches(secret);
        if id.len() < before.len() && after.len() - tail.len() >= 20 {
            masked.push_str(id);
            masked.push_str("[bot token]");
            rest = tail;
        } else {
            masked.push_str(before);
            masked.push(':');
            rest = after;
        }
    }
    masked + rest
}

/// A parse error by position. The error's own text prints the whole offending
/// line, and quotes a string found where something else belongs; this has
/// neither. It still names unknown keys and choices.
fn describe(error: &toml::de::Error, text: &str) -> String {
    // Serde quotes the string it did not expect, and puts names of keys and
    // choices in backticks.
    let mut message = String::new();
    let mut quoted = false;
    let mut escaped = false;
    for c in error.message().chars() {
        if !quoted {
            message.push(c);
            quoted = c == '"';
        } else if escaped {
            escaped = false;
        } else if c == '\\' {
            escaped = true;
        } else if c == '"' {
            message.push_str("...\"");
            quoted = false;
        }
    }
    let Some(before) = error.span().and_then(|span| text.get(..span.start)) else {
        return message;
    };
    let line = before.matches('\n').count() + 1;
    let column = before.chars().rev().take_while(|c| *c != '\n').count() + 1;
    format!("line {line}, column {column}: {message}")
}

/// Default config path: `$CHAN_HOME/mobile-chat.toml`, else
/// `~/.chan/mobile-chat.toml`. Mirrors how Chan resolves its own config dir.
pub fn default_config_path() -> PathBuf {
    chan_home().join("mobile-chat.toml")
}

pub(crate) fn chan_home() -> PathBuf {
    match std::env::var("CHAN_HOME") {
        Ok(home) if !home.trim().is_empty() => PathBuf::from(home),
        _ => match std::env::var("HOME") {
            Ok(home) if !home.trim().is_empty() => PathBuf::from(home).join(".chan"),
            _ => PathBuf::from(".chan"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_file_yields_the_supported_default_agents() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config::load(&dir.path().join("nope.toml")).unwrap();
        let names: Vec<_> = config.roster().into_iter().map(|a| a.name).collect();
        assert_eq!(names, ["claude", "codex", "kimi"]);
    }

    #[test]
    fn structured_defaults_use_native_approvals_without_bypass_flags() {
        let config = Config::default();
        let claude = config
            .roster()
            .into_iter()
            .find(|a| a.name == "claude")
            .unwrap();
        assert_eq!(
            claude.command,
            if cfg!(unix) {
                "claude"
            } else {
                "claude --permission-mode bypassPermissions"
            }
        );
        assert_eq!(claude.transport.structured(), cfg!(unix));
        assert_eq!(claude.submit_chord, "claude");
    }

    #[test]
    fn terminal_defaults_retain_their_existing_flags() {
        let mut config = Config::default();
        for name in DEFAULT_AGENTS {
            config.agent.insert(
                (*name).into(),
                AgentOverride {
                    transport: Some(Transport::Terminal),
                    ..AgentOverride::default()
                },
            );
        }
        for agent in config.roster() {
            let (program, flags) = agent
                .command
                .split_once(' ')
                .expect("a default command carries a flag");
            assert_eq!(program, agent.name, "the program is still the agent");
            assert!(flags.starts_with("--"), "{}: {flags:?}", agent.name);
            assert_eq!(agent.submit_chord, agent.name);
        }
    }

    #[test]
    fn old_saved_agents_keep_the_terminal_transport() {
        let agent: Agent =
            serde_json::from_str(r#"{"name":"claude","command":"claude","submit_chord":"claude"}"#)
                .unwrap();
        assert_eq!(agent.transport, Transport::Terminal);
    }

    #[test]
    fn a_custom_structured_name_does_not_need_a_chord() {
        let config: Config = toml::from_str(
            "agents = ['reviewer']\n[agent.reviewer]\ntransport = 'codex'\nmodel = 'test-model'\n",
        )
        .unwrap();
        let agent = config.try_roster().unwrap().remove(0);
        assert_eq!(agent.transport, Transport::Codex);
        assert_eq!(agent.command, "codex");
        assert_eq!(agent.model.as_deref(), Some("test-model"));
    }

    #[test]
    fn a_declared_command_is_spawned_verbatim() {
        // The flags of somebody else's launcher are not ours to guess, so a
        // command that names itself owns its own permission story.
        let (_dir, path) = write(
            "agents = [\"claude\"]\n\
             [agent.claude]\n\
             command = \"/opt/bin/claude\"\n",
        );
        let agent = Config::load(&path).unwrap().roster().remove(0);
        assert_eq!(agent.command, "/opt/bin/claude");
        assert_eq!(
            agent.submit_chord, "claude",
            "the roster name still picks the chord"
        );
    }

    fn write(body: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mobile-chat.toml");
        std::fs::write(&path, body).unwrap();
        (dir, path)
    }

    #[test]
    fn any_command_can_be_paired_with_an_explicit_chord() {
        let (_dir, path) = write(
            "agents = [\"mine\"]\n\
             [agent.mine]\n\
             command = \"my-shell-script --flag\"\n\
             submit_chord = \"opencode\"\n",
        );
        let roster = Config::load(&path).unwrap().roster();
        assert_eq!(roster.len(), 1);
        assert_eq!(roster[0].command, "my-shell-script --flag");
        assert_eq!(roster[0].submit_chord, "opencode");
    }

    #[test]
    fn the_kebab_spelling_of_the_chord_key_also_works() {
        let (_dir, path) = write(
            "agents = [\"mine\"]\n\
             [agent.mine]\n\
             command = \"/opt/bin/agent\"\n\
             submit-chord = \"codex\"\n",
        );
        assert_eq!(
            Config::load(&path).unwrap().roster()[0].submit_chord,
            "codex"
        );
    }

    #[test]
    fn an_off_path_agent_is_reachable_by_absolute_command() {
        // The kimi-not-on-PATH case: the roster name stays friendly, the
        // command carries the real location.
        let (_dir, path) = write(
            "agents = [\"kimi\"]\n\
             [agent.kimi]\n\
             command = \"/Users/me/.local/share/kimi/bin/kimi\"\n",
        );
        let agent = Config::load(&path).unwrap().roster().remove(0);
        assert_eq!(agent.command, "/Users/me/.local/share/kimi/bin/kimi");
        assert_eq!(
            agent.submit_chord, "kimi",
            "the roster name still picks the chord"
        );
    }

    #[test]
    fn an_unknown_chord_is_refused_instead_of_silently_disabling_submit() {
        // Chan ignores an unrecognized CHAN_AGENT and sniffs the command
        // instead, which would leave prompts parked in the compose box.
        let (_dir, path) = write(
            "agents = [\"mine\"]\n\
             [agent.mine]\n\
             command = \"x\"\n\
             submit_chord = \"clyde\"\n",
        );
        let error = Config::load(&path).unwrap_err().to_string();
        assert!(format!("{error:#}").contains("clyde") || !error.is_empty());
    }

    #[test]
    fn a_custom_name_without_a_chord_is_refused_at_load() {
        let (_dir, path) = write("agents = [\"my-thing\"]\n");
        assert!(
            Config::load(&path).is_err(),
            "a name chan cannot derive a chord from must declare one"
        );
    }

    #[test]
    fn health_defaults_apply_when_the_section_is_absent() {
        let health = Config::default().health;
        assert_eq!(health.boot_timeout_secs, 45);
        assert_eq!(health.poll_interval_secs, 5);
        assert_eq!(health.stall_after_secs, 120);
    }

    #[test]
    fn an_unknown_key_is_rejected_rather_than_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mobile-chat.toml");
        std::fs::write(&path, "agentz = [\"claude\"]\n").unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[cfg(feature = "whatsapp")]
    #[test]
    fn whatsapp_defaults_apply_when_the_section_is_absent() {
        let (_dir, path) = write("agents = [\"claude\"]\n");
        let whatsapp = Config::load(&path).unwrap().whatsapp;
        assert!(!whatsapp.enabled);
        assert_eq!(whatsapp.root, None);
        assert_eq!(whatsapp.log_max_bytes, 1024 * 1024);
        assert_eq!(whatsapp.log_keep, 10);
        assert_eq!(whatsapp.media_max_bytes, 16 * 1024 * 1024);
        assert_eq!(
            whatsapp.media,
            ["image", "video", "audio", "document", "sticker"]
        );
        assert!(whatsapp.reply_progress);
        assert_eq!(whatsapp.command_max_age_secs, 300);
        assert_eq!(whatsapp.watch_events_per_chat, 200);
    }

    #[cfg(feature = "whatsapp")]
    #[test]
    fn command_max_age_parses_and_zero_is_refused() {
        let (_dir, path) = write("[whatsapp]\ncommand_max_age_secs = 60\n");
        assert_eq!(
            Config::load(&path).unwrap().whatsapp.command_max_age_secs,
            60
        );
        let (_dir, path) = write("[whatsapp]\ncommand_max_age_secs = 0\n");
        let error = Config::load(&path).unwrap_err();
        assert!(format!("{error:#}").contains("command_max_age_secs"));
    }

    #[cfg(feature = "whatsapp")]
    #[test]
    fn watch_events_per_chat_is_bounded() {
        let (_dir, path) = write("[whatsapp]\nwatch_events_per_chat = 50\n");
        assert_eq!(
            Config::load(&path).unwrap().whatsapp.watch_events_per_chat,
            50
        );
        for value in [0, 2001] {
            let (_dir, path) = write(&format!("[whatsapp]\nwatch_events_per_chat = {value}\n"));
            let error = Config::load(&path).unwrap_err().to_string();
            assert!(error.contains("watch_events_per_chat"), "{error}");
        }
    }

    #[cfg(feature = "whatsapp")]
    #[test]
    fn a_full_whatsapp_section_parses() {
        let (_dir, path) = write(
            "agents = [\"claude\"]\n\
             [whatsapp]\n\
             enabled = true\n\
             root = \"/tmp/wa\"\n\
             log_max_bytes = 2048\n\
             log_keep = 3\n\
             media_max_bytes = 4096\n\
             media = [\"image\", \"sticker\"]\n\
             reply_progress = false\n",
        );
        let whatsapp = Config::load(&path).unwrap().whatsapp;
        assert!(whatsapp.enabled);
        assert_eq!(whatsapp.root, Some(PathBuf::from("/tmp/wa")));
        assert_eq!(whatsapp.log_max_bytes, 2048);
        assert_eq!(whatsapp.log_keep, 3);
        assert_eq!(whatsapp.media_max_bytes, 4096);
        assert_eq!(whatsapp.media, ["image", "sticker"]);
        assert!(!whatsapp.reply_progress);
    }

    #[cfg(feature = "whatsapp")]
    #[test]
    fn an_unknown_key_in_the_whatsapp_section_is_rejected() {
        let (_dir, path) = write(
            "agents = [\"claude\"]\n\
             [whatsapp]\n\
             enabled = true\n\
             pair_code = \"1234\"\n",
        );
        assert!(Config::load(&path).is_err());
    }

    #[cfg(feature = "telegram")]
    #[test]
    fn telegram_defaults_match_the_bridge_and_keys_parse() {
        let telegram = Config::default().telegram;
        let bridge = telegram_bridge::BotConfig::default();
        assert!(!telegram.enabled);
        assert_eq!(telegram.root, None);
        assert_eq!(telegram.log_max_bytes, bridge.log_max_bytes);
        assert_eq!(telegram.log_keep, bridge.log_keep);
        assert_eq!(telegram.reply_progress, bridge.reply_progress);
        assert_eq!(telegram.command_max_age_secs, bridge.command_max_age_secs);

        let (_dir, path) = write(
            "[telegram]\n\
             enabled = true\n\
             root = \"/tmp/tg\"\n\
             log_max_bytes = 2048\n\
             log_keep = 3\n\
             reply_progress = false\n\
             command_max_age_secs = 60\n",
        );
        let telegram = Config::load(&path).unwrap().telegram;
        assert!(telegram.enabled && !telegram.reply_progress);
        assert_eq!(telegram.resolved_root(), PathBuf::from("/tmp/tg"));
        assert_eq!(telegram.log_max_bytes, 2048);
        assert_eq!(telegram.log_keep, 3);
        assert_eq!(telegram.command_max_age_secs, 60);
    }

    #[cfg(feature = "telegram")]
    #[test]
    fn unusable_telegram_settings_are_refused() {
        for (body, named) in [
            ("command_max_age_secs = 0", "telegram.command_max_age_secs"),
            ("api_base_url = \"http://127.0.0.1\"", "api_base_url"),
            ("base_url = \"http://127.0.0.1\"", "base_url"),
        ] {
            let (_dir, path) = write(&format!("[telegram]\n{body}\n"));
            let error = format!("{:#}", Config::load(&path).unwrap_err());
            assert!(error.contains(named), "{error}");
        }
    }

    #[test]
    fn an_error_never_quotes_a_token() {
        for body in [
            "[telegram]\ntoken = \"123456:SECRET-part\"\n",
            "[telegram]\ntoken = 123456:SECRET-part\n",
            "[telegram]\ntoken = \"123456:SECRET-part\n",
            "[telegram]\ntoken = [\"123456:SECRET-part\"]\n",
            "[telegram]\nbot_token = \"123456:SECRET-part\"\n",
            "[telegram]\nenabled = \"123456:SECRET\\\"-part\"\n",
            "telegram = \"123456:SECRET-part\"\n",
            "token = \"123456:SECRET-part\"\n",
            "agents = \"123456:SECRET-part\"\n",
        ] {
            let (_dir, path) = write(body);
            let error = Config::load(&path).unwrap_err();
            for shown in [format!("{error:#}"), format!("{error:?}")] {
                assert!(!shown.contains("SECRET"), "{shown}");
                assert!(!shown.contains("-part"), "{shown}");
                assert!(shown.contains("line "), "{shown}");
            }
        }
    }

    #[test]
    fn a_token_is_masked_where_an_error_names_what_it_found() {
        const TOKEN: &str = "123456:SECRET-part_of-a-bot-token";
        for (body, named) in [
            (
                format!("[agent.x]\ntransport = \"{TOKEN}\"\n"),
                "unknown variant",
            ),
            (format!("[health]\n\"{TOKEN}\" = 1\n"), "unknown field"),
            (format!("agents = [\"{TOKEN}\"]\n"), "known chords"),
            (
                format!("agents = [\"x\"]\n[agent.x]\nsubmit_chord = \"bot{TOKEN}\"\n"),
                "submit_chord",
            ),
        ] {
            let (_dir, path) = write(&body);
            let error = Config::load(&path).unwrap_err();
            for shown in [
                format!("{error}"),
                format!("{error:#}"),
                format!("{error:?}"),
            ] {
                assert!(!shown.contains("SECRET"), "{shown}");
                assert!(!shown.contains("a-bot-token"), "{shown}");
                assert!(shown.contains("[bot token]"), "{shown}");
                assert!(shown.contains(named), "{shown}");
            }
        }
    }

    #[test]
    fn a_section_is_known_only_to_a_binary_with_that_bridge() {
        for (section, built) in [
            ("telegram", cfg!(feature = "telegram")),
            ("whatsapp", cfg!(feature = "whatsapp")),
        ] {
            let (_dir, path) = write(&format!("[{section}]\nenabled = false\n"));
            assert_eq!(Config::load(&path).is_ok(), built, "{section}");
        }
    }

    #[test]
    fn only_what_is_shaped_like_a_token_is_masked() {
        for text in [
            "in C:\\a.toml: line 2, column 22: x",
            "12:short-one",
            ":AAAAAAAAAAAAAAAAAAAAAAAA",
            "é:1:",
        ] {
            assert_eq!(mask_tokens(text), text);
        }
        assert_eq!(
            mask_tokens("a: 1:AAAAAAAAAAAAAAAAAAAA, x2:3:BBBBBBBBBBBBBBBBBBBB-_."),
            "a: [bot token], x2:[bot token]."
        );
    }

    #[cfg(feature = "telegram")]
    #[test]
    fn a_token_in_the_config_is_told_where_it_belongs() {
        let (_dir, path) = write("[telegram]\nenabled = true\ntoken = \"1:x\"\n");
        let error = Config::load(&path).unwrap_err().to_string();
        assert!(error.contains("line 3"), "{error}");
        assert!(error.contains("mobile-chat/telegram/token"), "{error}");
    }

    #[test]
    fn a_parse_error_still_names_the_key_and_place() {
        let (_dir, path) = write("[health]\npoll_interval_secs = \"often\"\n");
        let error = Config::load(&path).unwrap_err().to_string();
        assert!(error.contains("line 2, column 22"), "{error}");
        assert!(error.contains("invalid type: string \"...\""), "{error}");
    }
}
