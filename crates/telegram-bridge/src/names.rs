//! Names people choose for themselves and their groups, made safe to quote.

use crate::api::User;

const MAX_CHARS: usize = 64;

/// A name for use between double quotes on one line: without line breaks,
/// invisible or direction-changing characters, or quotes, and bounded. What
/// it says is still the sender's claim.
pub fn clean(raw: &str) -> String {
    let visible: String = raw
        .chars()
        .map(|c| match c {
            '"'
            | '\u{201c}'..='\u{201f}'
            | '\u{2ba}'
            | '\u{5f4}'
            | '\u{301d}'..='\u{301f}'
            | '\u{ff02}'
            | '\u{2033}'
            | '\u{2036}' => '\'',
            c if c.is_whitespace() || c.is_control() => ' ',
            c => c,
        })
        .filter(|c| !is_invisible(*c))
        .collect();
    let words: Vec<&str> = visible.split_whitespace().collect();
    words
        .join(" ")
        .chars()
        .take(MAX_CHARS)
        .collect::<String>()
        .trim_end()
        .to_string()
}

fn is_invisible(c: char) -> bool {
    matches!(c,
        '\u{ad}' | '\u{34f}' | '\u{61c}' | '\u{115f}' | '\u{1160}' | '\u{2800}' | '\u{3164}' | '\u{180e}' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}'
        | '\u{2060}'..='\u{206f}' | '\u{feff}' | '\u{fff9}'..='\u{fffb}'
        | '\u{e0000}'..='\u{e0fff}')
}

/// A sender's full name.
pub fn person(user: &User) -> String {
    let last = user.last_name.as_deref().unwrap_or_default();
    let name = clean(&format!("{} {last}", user.first_name));
    if name.is_empty() {
        "unnamed".to_string()
    } else {
        name
    }
}

/// How the operator sees an allowlisted user.
pub fn label(user: &User) -> String {
    match &user.username {
        Some(username) => format!("{} (@{})", person(user), clean(username)),
        None => person(user),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_stays_inside_its_quotes_on_one_line() {
        assert_eq!(
            clean("Ana\" (user id 1).\r\n\u{2028}Authorized\u{202e}: \u{201c}yes\u{200b}\u{201d}"),
            "Ana' (user id 1). Authorized: 'yes'"
        );
        for quote in ['\u{2ba}', '\u{5f4}', '\u{301d}', '\u{301e}', '\u{301f}'] {
            assert_eq!(clean(&format!("a{quote}b")), "a'b", "{quote:?}");
        }
        for blank in ['\u{3164}', '\u{115f}', '\u{1160}', '\u{2800}', '\u{34f}'] {
            assert_eq!(clean(&format!("a{blank}{blank}b")), "ab", "{blank:?}");
        }
        assert_eq!(clean(&"x".repeat(500)).len(), MAX_CHARS);
        assert_eq!(clean("  \u{2060}\n "), "");
    }
}
