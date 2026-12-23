//! Loading the bot token, which is a password for the bot.

use std::ffi::OsString;
use std::fs;
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, bail};

use crate::api::BotToken;

/// Takes precedence over the token file.
pub const TOKEN_ENV: &str = "MOBILE_CHAT_TELEGRAM_TOKEN";

/// The token's file name under the bridge root.
pub const TOKEN_FILE: &str = "token";

/// Far more than a token takes.
const FILE_MAX_BYTES: u64 = 4096;

/// The token from [`TOKEN_ENV`], else from [`TOKEN_FILE`] in `root`; `None`
/// when neither is there. An unusable one is an error, which never quotes it.
pub fn load_token(root: &Path) -> Result<Option<BotToken>> {
    load(std::env::var_os(TOKEN_ENV), root)
}

fn load(env: Option<OsString>, root: &Path) -> Result<Option<BotToken>> {
    if let Some(value) = env.filter(|value| !value.is_empty()) {
        // `OsString` errors carry the value.
        let token = value.to_str().and_then(|raw| BotToken::parse(raw).ok());
        return match token {
            Some(token) => Ok(Some(token)),
            None => bail!("{TOKEN_ENV} is not a Telegram bot token."),
        };
    }
    let path = root.join(TOKEN_FILE);
    let shown = path.display();
    let found = match fs::symlink_metadata(&path) {
        Ok(found) => found,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("reading {shown}")),
    };
    if found.file_type().is_symlink() {
        bail!("{shown} is a symlink. Put the token in a regular file.");
    }
    if !found.is_file() {
        bail!("{shown} is not a regular file.");
    }
    let file = fs::File::open(&path).with_context(|| format!("reading {shown}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // Judge the file that was opened, not whatever has the name now.
        let opened = file.metadata()?;
        if (opened.dev(), opened.ino()) != (found.dev(), found.ino()) {
            bail!("{shown} changed while it was being read.");
        }
        if opened.mode() & 0o077 != 0 {
            bail!("{shown} is accessible to other users. Run: chmod 600 {shown}");
        }
    }
    let mut raw = Vec::new();
    file.take(FILE_MAX_BYTES)
        .read_to_end(&mut raw)
        .with_context(|| format!("reading {shown}"))?;
    match std::str::from_utf8(&raw).map(BotToken::parse) {
        Ok(Ok(token)) => Ok(Some(token)),
        _ => bail!("{shown} does not contain a Telegram bot token."),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    const TOKEN: &str = "123456:TEST-secret_part";

    fn write(path: &Path, content: &str, mode: u32) {
        fs::write(path, content).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn refused(env: Option<&str>, root: &Path) -> String {
        let error = format!("{:?}", load(env.map(Into::into), root).unwrap_err());
        assert!(!error.contains("secret"), "{error}");
        error
    }

    #[test]
    fn the_environment_wins_over_the_file() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(None, dir.path()).unwrap(), None);
        write(&dir.path().join(TOKEN_FILE), &format!("{TOKEN}\n"), 0o600);
        let from_file = load(Some("".into()), dir.path()).unwrap().unwrap();
        assert_eq!(from_file.expose(), TOKEN);
        let from_env = load(Some("9:env".into()), dir.path()).unwrap().unwrap();
        assert_eq!(from_env.expose(), "9:env");
        assert!(refused(Some("secret"), dir.path()).contains(TOKEN_ENV));
    }

    #[test]
    fn an_exposed_or_indirect_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(TOKEN_FILE);
        for mode in [0o640, 0o604, 0o620, 0o644] {
            write(&path, TOKEN, mode);
            assert!(refused(None, dir.path()).contains("chmod 600"));
        }
        write(&path, "secret junk", 0o600);
        refused(None, dir.path());

        let target = dir.path().join("elsewhere");
        write(&target, TOKEN, 0o600);
        fs::remove_file(&path).unwrap();
        symlink(&target, &path).unwrap();
        assert!(refused(None, dir.path()).contains("symlink"));
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        refused(None, dir.path());
    }
}
