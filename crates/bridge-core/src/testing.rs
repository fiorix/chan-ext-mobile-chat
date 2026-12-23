//! A minimal transport for this crate's tests.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::host::EntryView;
use crate::settings::{ChatSettings, SettingsDoc};
use crate::transport::{Rendered, Transport, ends_with_instructions};

const CHUNK_CHARS: usize = 3500;

/// What the last message of a question ends with.
pub(crate) const ENDING: &str = "or /cancel";

pub(crate) struct TestTransport;

pub(crate) type SettingsStore = crate::settings::SettingsStore<Settings>;
pub(crate) type ChatStore = crate::store::ChatStore<TestTransport>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Settings {
    pub version: u32,
    pub chats: BTreeMap<String, ChatSettings>,
}

impl SettingsDoc for Settings {
    const VERSION: u32 = 1;

    fn empty() -> Self {
        Settings {
            version: Self::VERSION,
            ..Settings::default()
        }
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn chats(&self) -> &BTreeMap<String, ChatSettings> {
        &self.chats
    }

    fn chats_mut(&mut self) -> &mut BTreeMap<String, ChatSettings> {
        &mut self.chats
    }
}

impl Transport for TestTransport {
    const NAME: &'static str = "Test";
    const LOG_TAG: &'static str = "test";
    const ID_PREFIX: &'static str = "test";
    type Settings = Settings;

    fn ends_question(logged: &str) -> bool {
        ends_with_instructions(logged, ENDING)
    }

    /// The body as written, cut at a fixed width with `(1/2)` markers.
    fn render(entry: &EntryView) -> Rendered {
        let chars: Vec<char> = entry.body.chars().collect();
        let parts: Vec<String> = chars
            .chunks(CHUNK_CHARS)
            .map(|part| part.iter().collect())
            .collect();
        let total = parts.len();
        let chunks = parts
            .into_iter()
            .enumerate()
            .map(|(index, part)| match total {
                1 => part,
                _ => format!("{part}\n({}/{total})", index + 1),
            })
            .collect();
        Rendered {
            text: entry.body.clone(),
            chunks,
        }
    }
}
