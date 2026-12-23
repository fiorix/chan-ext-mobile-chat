//! Markdown to Telegram's HTML subset, chunked to its message limit.
//!
//! Rendering goes through plain text plus styled spans, and tags are only
//! written once a chunk's text is fixed. That way the limit is measured on
//! what Telegram counts, the text after entity parsing, and a split cannot
//! land inside a tag or entity or leave one open.

use std::rc::Rc;

use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag as Md, TagEnd};

/// Telegram's limit for one message, after entity parsing. The API says
/// "characters" without a unit; UTF-16 units, which it uses for entity
/// offsets, never count less than code points, so they satisfy either reading.
pub const MESSAGE_MAX_UTF16: usize = 4096;

/// Room for `\n(n/total)` with four digits on each side.
const MARKER_RESERVE: usize = 12;

/// The smallest usable limit: the marker plus some text.
const MIN_LIMIT: usize = 32;

/// Longer URLs stay plain text, where chunking bounds them. In an attribute
/// they would be invisible to the limit.
const URL_MAX_BYTES: usize = 2048;

/// Widest padding of a table column, so one long cell does not push every
/// other row off a phone screen.
const COLUMN_PAD_MAX: usize = 30;

/// One message's worth of rendered text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// Self-contained HTML for `parse_mode=HTML`.
    pub html: String,
    /// The same text without markup, to send with no parse mode if Telegram
    /// refuses the HTML. Link targets follow their text when they fit.
    pub plain: String,
}

/// Render Markdown into messages of at most [`MESSAGE_MAX_UTF16`]. More than
/// one chunk carries `(n/total)` markers. Input with nothing to show gives no
/// chunks, since Telegram refuses an empty message.
pub fn render(markdown: &str) -> Vec<Chunk> {
    render_with_limit(markdown, MESSAGE_MAX_UTF16)
}

/// [`render`] with another limit, in UTF-16 units; at least 32 is used.
pub fn render_with_limit(markdown: &str, limit: usize) -> Vec<Chunk> {
    let mut options = Options::empty();
    options.insert(Options::ENABLE_STRIKETHROUGH);
    options.insert(Options::ENABLE_TABLES);
    options.insert(Options::ENABLE_TASKLISTS);
    let mut renderer = Renderer::default();
    for event in Parser::new_ext(markdown, options) {
        renderer.event(event);
    }
    renderer.doc.chunks(limit.max(MIN_LIMIT))
}

/// An HTML tag Telegram supports. A span's tags are listed outermost first,
/// in this order, which is also the nesting Telegram accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Tag {
    Quote,
    Link(Rc<str>),
    Bold,
    Italic,
    Strike,
    Code,
    Pre(Option<Rc<str>>),
}

impl Tag {
    fn open(&self, out: &mut String) {
        match self {
            Tag::Quote => out.push_str("<blockquote>"),
            Tag::Link(url) => {
                out.push_str("<a href=\"");
                escape(url, out);
                out.push_str("\">");
            }
            Tag::Bold => out.push_str("<b>"),
            Tag::Italic => out.push_str("<i>"),
            Tag::Strike => out.push_str("<s>"),
            Tag::Code => out.push_str("<code>"),
            Tag::Pre(None) => out.push_str("<pre>"),
            Tag::Pre(Some(language)) => {
                out.push_str("<pre><code class=\"language-");
                escape(language, out);
                out.push_str("\">");
            }
        }
    }

    fn close(&self) -> &'static str {
        match self {
            Tag::Quote => "</blockquote>",
            Tag::Link(_) => "</a>",
            Tag::Bold => "</b>",
            Tag::Italic => "</i>",
            Tag::Strike => "</s>",
            Tag::Code => "</code>",
            Tag::Pre(None) => "</pre>",
            Tag::Pre(Some(_)) => "</code></pre>",
        }
    }
}

/// These four are the only named entities Telegram decodes.
fn escape(text: &str, out: &mut String) {
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(c),
        }
    }
}

fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

struct Span {
    /// Byte offset where the span ends; it starts where the previous one ends.
    end: usize,
    tags: Vec<Tag>,
}

#[derive(Default)]
struct Doc {
    text: String,
    spans: Vec<Span>,
}

impl Doc {
    fn push(&mut self, text: &str, tags: Vec<Tag>) {
        if text.is_empty() {
            return;
        }
        self.text.push_str(text);
        let end = self.text.len();
        match self.spans.last_mut() {
            Some(last) if last.tags == tags => last.end = end,
            _ => self.spans.push(Span { end, tags }),
        }
    }

    fn is_preformatted(&self, offset: usize) -> bool {
        let index = self.spans.partition_point(|span| span.end <= offset);
        self.spans
            .get(index)
            .is_some_and(|span| matches!(span.tags.last(), Some(Tag::Pre(_))))
    }

    fn chunks(&self, limit: usize) -> Vec<Chunk> {
        let ranges = if self.text.trim().is_empty() {
            Vec::new()
        } else if utf16_len(self.text.trim_end()) <= limit {
            vec![(0, self.text.trim_end().len())]
        } else {
            self.split(limit - MARKER_RESERVE)
        };
        let total = ranges.len();
        ranges
            .into_iter()
            .enumerate()
            .map(|(index, (start, end))| {
                let marker = if total > 1 {
                    format!("\n({}/{total})", index + 1)
                } else {
                    String::new()
                };
                let mut plain = self.plain(start, end, true) + &marker;
                if utf16_len(&plain) > limit {
                    plain = self.plain(start, end, false) + &marker;
                }
                Chunk {
                    html: self.html(start, end) + &marker,
                    plain,
                }
            })
            .collect()
    }

    /// Byte ranges of at most `budget` UTF-16 units each, blank ones dropped.
    fn split(&self, budget: usize) -> Vec<(usize, usize)> {
        let mut ranges = Vec::new();
        let mut start = 0;
        while start < self.text.len() {
            let rest = &self.text[start..];
            if rest.starts_with('\n') && !self.is_preformatted(start) {
                start += 1;
                continue;
            }
            let mut units = 0;
            let window = rest
                .char_indices()
                .find(|(_, c)| {
                    units += c.len_utf16();
                    units > budget
                })
                .map_or(rest.len(), |(index, _)| index);
            let (len, skip) = if window == rest.len() {
                (window, 0)
            } else {
                self.boundary(start, window)
            };
            let piece = &self.text[start..start + len];
            let kept = if self.is_preformatted(start + len - 1) {
                piece.trim_end_matches('\n')
            } else {
                piece.trim_end()
            };
            if !kept.trim().is_empty() {
                ranges.push((start, start + kept.len()));
            }
            start += len + skip;
        }
        ranges
    }

    /// Where to cut the window of `len` bytes at `start`, and how many
    /// separator bytes to drop after the cut. Boundaries in the first half
    /// are a second choice, so a short heading is not sent alone ahead of a
    /// long block.
    fn boundary(&self, start: usize, len: usize) -> (usize, usize) {
        // One byte more, so a separator right after a full window counts.
        let window = &self.text.as_bytes()[start..start + len + 1];
        let newline = |min: usize, paragraph: bool| {
            (min.max(1)..window.len()).rev().find(|&at| {
                window[at] == b'\n'
                    && (!paragraph
                        // A blank line in code is not a paragraph: cutting
                        // there would split a block that fits in one piece.
                        || (window[at - 1] == b'\n' && !self.is_preformatted(start + at)))
            })
        };
        let half = len / 2;
        newline(half, true)
            .or_else(|| newline(half, false))
            .or_else(|| newline(0, true))
            .or_else(|| newline(0, false))
            .or_else(|| {
                // The separator is dropped, which would alter code.
                (1..window.len())
                    .rev()
                    .find(|&at| window[at] == b' ' && !self.is_preformatted(start + at))
            })
            .map_or((len, 0), |at| (at, 1))
    }

    /// The styled pieces of a byte range.
    fn pieces(&self, start: usize, end: usize) -> Vec<(&str, &[Tag])> {
        let mut pieces = Vec::new();
        let first = self.spans.partition_point(|span| span.end <= start);
        let mut from = start;
        for span in &self.spans[first..] {
            if from >= end {
                break;
            }
            let to = span.end.min(end);
            pieces.push((&self.text[from..to], span.tags.as_slice()));
            from = to;
        }
        pieces
    }

    fn html(&self, start: usize, end: usize) -> String {
        let mut out = String::new();
        let mut open: &[Tag] = &[];
        for (text, tags) in self.pieces(start, end) {
            let shared = open.iter().zip(tags).take_while(|(a, b)| a == b).count();
            for tag in open[shared..].iter().rev() {
                out.push_str(tag.close());
            }
            for tag in &tags[shared..] {
                tag.open(&mut out);
            }
            open = tags;
            escape(text, &mut out);
        }
        for tag in open.iter().rev() {
            out.push_str(tag.close());
        }
        out
    }

    fn plain(&self, start: usize, end: usize, with_urls: bool) -> String {
        if !with_urls {
            return self.text[start..end].to_string();
        }
        let link = |tags: &[Tag]| {
            tags.iter().find_map(|tag| match tag {
                Tag::Link(url) => Some(url.clone()),
                _ => None,
            })
        };
        let mut out = String::new();
        // The open link and where its text starts in `out`.
        let mut current: Option<(Rc<str>, usize)> = None;
        for (text, tags) in self.pieces(start, end) {
            let next = link(tags);
            if current.as_ref().map(|(url, _)| url) != next.as_ref() {
                append_url(&mut out, current.take());
                current = next.map(|url| (url, out.len()));
            }
            out.push_str(text);
        }
        append_url(&mut out, current);
        out
    }
}

fn append_url(out: &mut String, link: Option<(Rc<str>, usize)>) {
    if let Some((url, start)) = link
        && out[start..] != *url
    {
        out.push_str(&format!(" ({url})"));
    }
}

/// Whether `url` may become a link. Only web links do: `tg://` can trigger
/// in-app actions and mentions, which agent output must not. Anything else is
/// shown as text.
fn is_linkable(url: &str) -> bool {
    let Some((scheme, rest)) = url.split_once("://") else {
        return false;
    };
    ["http", "https"]
        .iter()
        .any(|allowed| scheme.eq_ignore_ascii_case(allowed))
        && !rest.is_empty()
        && url.len() <= URL_MAX_BYTES
        && !url.chars().any(|c| c.is_whitespace() || c.is_control())
}

struct Link {
    url: Rc<str>,
    linkable: bool,
    /// Where the link's text starts in the current sink.
    start: usize,
}

#[derive(Default)]
struct Renderer {
    doc: Doc,
    /// Newlines owed before the next text.
    pending: usize,
    /// One entry per open list: the next number, or `None` for bullets.
    lists: Vec<Option<u64>>,
    quote: usize,
    bold: usize,
    italic: usize,
    strike: usize,
    links: Vec<Link>,
    /// The open code or HTML block, held back to trim its final newline.
    block: Option<String>,
    language: Option<Rc<str>>,
    /// The open table's rows; while set, text goes to the last cell.
    table: Option<Vec<Vec<String>>>,
}

impl Renderer {
    /// The tags for text at this point. Telegram allows code inside a quote
    /// only, so a link keeps its target over the code style and code drops
    /// the emphasis around it.
    fn tags(&self, code: Option<Tag>) -> Vec<Tag> {
        let mut tags = Vec::new();
        if self.quote > 0 {
            tags.push(Tag::Quote);
        }
        let link = self.links.iter().find(|link| link.linkable);
        if let Some(link) = link {
            tags.push(Tag::Link(link.url.clone()));
        }
        match code {
            Some(code) if link.is_none() => tags.push(code),
            _ => {
                if self.bold > 0 {
                    tags.push(Tag::Bold);
                }
                if self.italic > 0 {
                    tags.push(Tag::Italic);
                }
                if self.strike > 0 {
                    tags.push(Tag::Strike);
                }
            }
        }
        tags
    }

    fn flush(&mut self) {
        let newlines = std::mem::take(&mut self.pending);
        if !self.doc.text.is_empty() {
            let tags = if self.quote > 0 {
                vec![Tag::Quote]
            } else {
                Vec::new()
            };
            self.doc.push(&"\n".repeat(newlines), tags);
        }
    }

    fn push(&mut self, text: &str, code: Option<Tag>) {
        // Telegram drops carriage returns and other control characters.
        let text: String = text
            .chars()
            .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
            .collect();
        if let Some(cell) = self.cell() {
            cell.push_str(&text.replace('\n', " "));
            return;
        }
        self.flush();
        let tags = self.tags(code);
        self.doc.push(&text, tags);
    }

    fn cell(&mut self) -> Option<&mut String> {
        self.table.as_mut()?.last_mut()?.last_mut()
    }

    /// Length of whatever [`push`](Self::push) appends to.
    fn sink_len(&mut self) -> usize {
        match self.cell() {
            Some(cell) => cell.len(),
            None => self.doc.text.len(),
        }
    }

    /// Start a block on its own line, also after text that had no paragraph
    /// of its own, as in a tight list item.
    fn start_block(&mut self) {
        if self.pending == 0 && !self.doc.text.ends_with(['\n', ' ']) {
            self.pending = 1;
        }
        self.flush();
    }

    fn end_block(&mut self) {
        self.pending = if self.lists.is_empty() { 2 } else { 1 };
    }

    fn start_link(&mut self, url: &str) {
        if self.table.is_none() {
            self.flush();
        }
        let start = self.sink_len();
        self.links.push(Link {
            url: url.into(),
            // A preformatted table cannot hold links.
            linkable: self.table.is_none() && is_linkable(url),
            start,
        });
    }

    fn end_link(&mut self, suffix: &str) {
        let Some(start) = self.links.last().map(|link| link.start) else {
            return;
        };
        if self.sink_len() == start {
            let url = self.links[self.links.len() - 1].url.clone();
            self.push(&url, None);
        }
        let label = match self.cell() {
            Some(cell) => cell[start..].to_string(),
            None => self.doc.text[start..].to_string(),
        };
        let linked = self.links.iter().any(|link| link.linkable);
        let link = self.links.pop();
        self.push(suffix, None);
        if let Some(link) = link
            && !linked
            && *label != *link.url
        {
            self.push(&format!(" ({})", link.url), None);
        }
    }

    fn end_table(&mut self) {
        let rows = self.table.take().unwrap_or_default();
        let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
        let widths: Vec<usize> = (0..columns)
            .map(|column| {
                rows.iter()
                    .filter_map(|row| row.get(column))
                    .map(|cell| cell.chars().count())
                    .max()
                    .unwrap_or(0)
                    .min(COLUMN_PAD_MAX)
            })
            .collect();
        let mut lines: Vec<String> = rows
            .iter()
            .map(|row| {
                let cells: Vec<String> = row
                    .iter()
                    .zip(&widths)
                    .map(|(cell, width)| format!("{cell:<width$}"))
                    .collect();
                cells.join(" | ").trim_end().to_string()
            })
            .collect();
        let rule: Vec<String> = widths.iter().map(|width| "-".repeat(*width)).collect();
        lines.insert(lines.len().min(1), rule.join("-+-"));
        self.push(&lines.join("\n"), Some(Tag::Pre(None)));
    }

    fn event(&mut self, event: Event<'_>) {
        match event {
            Event::Start(tag) => self.start(tag),
            Event::End(tag) => self.end(tag),
            Event::Text(text) => match &mut self.block {
                Some(block) => block.push_str(&text),
                None => self.push(&text, None),
            },
            Event::Code(code) => self.push(&code.replace('\n', " "), Some(Tag::Code)),
            // Shown literally: dropping it would silently turn prose such as
            // `Vec<String>` into something else.
            Event::Html(html) => match &mut self.block {
                Some(block) => block.push_str(&html),
                None => self.push(&html, None),
            },
            Event::InlineHtml(html) => {
                let is_break = matches!(
                    html.to_ascii_lowercase().as_str(),
                    "<br>" | "<br/>" | "<br />"
                );
                self.push(if is_break { "\n" } else { &html }, None);
            }
            Event::SoftBreak | Event::HardBreak => self.push("\n", None),
            Event::Rule => {
                self.start_block();
                self.push("---", None);
                self.end_block();
            }
            Event::TaskListMarker(done) => self.push(if done { "[x] " } else { "[ ] " }, None),
            // The parser options that produce these are off.
            Event::FootnoteReference(_) | Event::InlineMath(_) | Event::DisplayMath(_) => {}
        }
    }

    fn start(&mut self, tag: Md<'_>) {
        match tag {
            Md::Paragraph => self.start_block(),
            Md::Heading { .. } => {
                self.start_block();
                self.bold += 1;
            }
            Md::BlockQuote(_) => {
                self.start_block();
                self.quote += 1;
            }
            Md::CodeBlock(_) | Md::HtmlBlock => {
                self.start_block();
                self.block = Some(String::new());
                if let Md::CodeBlock(CodeBlockKind::Fenced(info)) = tag {
                    self.language = language(&info);
                }
            }
            Md::List(first) => self.lists.push(first),
            Md::Item => {
                if self.pending == 0 && !self.doc.text.ends_with('\n') {
                    self.pending = 1;
                }
                let indent = "  ".repeat(self.lists.len().saturating_sub(1));
                let marker = match self.lists.last_mut() {
                    Some(Some(number)) => {
                        let marker = format!("{number}. ");
                        *number += 1;
                        marker
                    }
                    _ => "- ".to_string(),
                };
                self.push(&format!("{indent}{marker}"), None);
            }
            Md::Table(_) => {
                self.start_block();
                self.table = Some(Vec::new());
            }
            Md::TableHead | Md::TableRow => {
                if let Some(rows) = &mut self.table {
                    rows.push(Vec::new());
                }
            }
            Md::TableCell => {
                if let Some(row) = self.table.as_mut().and_then(|rows| rows.last_mut()) {
                    row.push(String::new());
                }
            }
            Md::Emphasis => self.italic += 1,
            Md::Strong => self.bold += 1,
            Md::Strikethrough => self.strike += 1,
            Md::Link { dest_url, .. } => self.start_link(&dest_url),
            Md::Image { dest_url, .. } => {
                self.push("[image: ", None);
                self.start_link(&dest_url);
            }
            Md::FootnoteDefinition(_)
            | Md::DefinitionList
            | Md::DefinitionListTitle
            | Md::DefinitionListDefinition
            | Md::MetadataBlock(_) => {}
        }
    }

    fn end(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Paragraph => self.end_block(),
            TagEnd::Heading(_) => {
                self.bold -= 1;
                self.end_block();
            }
            TagEnd::BlockQuote(_) => {
                self.quote -= 1;
                self.end_block();
            }
            TagEnd::CodeBlock => {
                let code = self.block.take().unwrap_or_default();
                let language = self.language.take();
                self.push(code.trim_end_matches('\n'), Some(Tag::Pre(language)));
                self.end_block();
            }
            TagEnd::HtmlBlock => {
                let html = self.block.take().unwrap_or_default();
                self.push(html.trim_end_matches('\n'), None);
                self.end_block();
            }
            TagEnd::List(_) => {
                self.lists.pop();
                self.end_block();
            }
            TagEnd::Item => self.pending = 1,
            TagEnd::Table => {
                self.end_table();
                self.end_block();
            }
            TagEnd::Emphasis => self.italic -= 1,
            TagEnd::Strong => self.bold -= 1,
            TagEnd::Strikethrough => self.strike -= 1,
            TagEnd::Link => self.end_link(""),
            TagEnd::Image => self.end_link("]"),
            TagEnd::TableHead
            | TagEnd::TableRow
            | TagEnd::TableCell
            | TagEnd::FootnoteDefinition
            | TagEnd::DefinitionList
            | TagEnd::DefinitionListTitle
            | TagEnd::DefinitionListDefinition
            | TagEnd::MetadataBlock(_) => {}
        }
    }
}

/// The language of a fence's info string, if it is a plain name.
fn language(info: &str) -> Option<Rc<str>> {
    let name = info.split([' ', '\t', ',', '{']).next()?;
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '_' | '#' | '.');
    (!name.is_empty() && name.len() <= 32 && name.chars().all(plain)).then(|| name.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(markdown: &str) -> String {
        let chunks = render(markdown);
        assert_eq!(chunks.len(), 1, "{chunks:?}");
        chunks[0].html.clone()
    }

    /// Parse a chunk the way Telegram would: known tags only, closed in
    /// order, and only the named entities it decodes. Returns the text.
    fn parse(html: &str) -> Result<String, String> {
        let mut text = String::new();
        let mut open: Vec<&str> = Vec::new();
        let mut rest = html;
        while let Some(c) = rest.chars().next() {
            if c == '<' {
                let end = rest.find('>').ok_or("unterminated tag")?;
                let tag = &rest[1..end];
                rest = &rest[end + 1..];
                if let Some(name) = tag.strip_prefix('/') {
                    if open.pop() != Some(name) {
                        return Err(format!("unexpected </{name}>"));
                    }
                    continue;
                }
                let (name, attribute) = tag.split_once(' ').unwrap_or((tag, ""));
                let valid = match name {
                    "a" => attribute.starts_with("href=\"") && attribute.matches('"').count() == 2,
                    "code" => {
                        attribute.is_empty()
                            || (attribute.starts_with("class=\"language-")
                                && open.last() == Some(&"pre"))
                    }
                    "b" | "i" | "s" | "pre" | "blockquote" => attribute.is_empty(),
                    _ => false,
                };
                if !valid || open.contains(&name) {
                    return Err(format!("bad tag <{tag}> inside {open:?}"));
                }
                let mono = matches!(name, "pre" | "code");
                if mono && open.iter().any(|t| !matches!(*t, "blockquote" | "pre")) {
                    return Err(format!("<{name}> inside {open:?}"));
                }
                open.push(name);
            } else if c == '&' {
                let end = rest.find(';').ok_or("unterminated entity")?;
                text.push(match &rest[..=end] {
                    "&amp;" => '&',
                    "&lt;" => '<',
                    "&gt;" => '>',
                    "&quot;" => '"',
                    other => return Err(format!("unknown entity {other}")),
                });
                rest = &rest[end + 1..];
            } else if c == '>' {
                return Err("bare >".to_string());
            } else {
                text.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
        if open.is_empty() {
            Ok(text)
        } else {
            Err(format!("left open: {open:?}"))
        }
    }

    fn check(markdown: &str, limit: usize) -> Vec<Chunk> {
        let chunks = render_with_limit(markdown, limit);
        let total = chunks.len();
        for (index, chunk) in chunks.iter().enumerate() {
            let text = parse(&chunk.html).unwrap_or_else(|e| panic!("{e} in {chunk:?}"));
            assert!(text.encode_utf16().count() <= limit, "{chunk:?}");
            assert!(chunk.plain.encode_utf16().count() <= limit, "{chunk:?}");
            assert!(!text.trim().is_empty());
            let marker = format!("\n({}/{total})", index + 1);
            assert_eq!(text.ends_with(&marker), total > 1, "{chunk:?}");
        }
        chunks
    }

    /// The text of all chunks without their markers.
    fn joined(chunks: &[Chunk], separator: &str) -> String {
        let bodies: Vec<String> = chunks
            .iter()
            .map(|chunk| {
                let text = parse(&chunk.html).unwrap();
                match text.rsplit_once('\n') {
                    Some((body, _)) if chunks.len() > 1 => body.to_string(),
                    _ => text,
                }
            })
            .collect();
        bodies.join(separator)
    }

    #[test]
    fn inline_styles_map_to_tags() {
        assert_eq!(
            one("**b** *i* ~~s~~ `c`"),
            "<b>b</b> <i>i</i> <s>s</s> <code>c</code>"
        );
        assert_eq!(one("**a *b***"), "<b>a <i>b</i></b>");
    }

    #[test]
    fn code_is_not_nested_in_emphasis_or_links() {
        assert_eq!(one("**a `b` c**"), "<b>a </b><code>b</code><b> c</b>");
        assert_eq!(
            one("[`f`](https://e.com)"),
            "<a href=\"https://e.com\">f</a>"
        );
    }

    #[test]
    fn hostile_input_is_escaped() {
        assert_eq!(
            one("a <script>alert(\"1\")</script> & b"),
            "a &lt;script&gt;alert(&quot;1&quot;)&lt;/script&gt; &amp; b"
        );
        assert_eq!(
            one("<div onclick=x>\n</div>"),
            "&lt;div onclick=x&gt;\n&lt;/div&gt;"
        );
        assert_eq!(one("`</code><b>`"), "<code>&lt;/code&gt;&lt;b&gt;</code>");
        assert_eq!(one("Vec<String>"), "Vec&lt;String&gt;");
        assert_eq!(one("a<br>b"), "a\nb");
        assert_eq!(
            one("[x](<https://e.com/?a=\"><b>&c=1>)"),
            "[x](<a href=\"https://e.com/?a=&quot;\">https://e.com/?a=&quot;</a>&lt;b&gt;&amp;c=1&gt;)"
        );
        assert_eq!(
            one("[x](https://e.com/?a=\"onclick=\"y&c='1')"),
            "<a href=\"https://e.com/?a=&quot;onclick=&quot;y&amp;c='1'\">x</a>"
        );
    }

    #[test]
    fn only_safe_schemes_become_links() {
        for (markdown, expected) in [
            ("[a](tg://user?id=1)", "a (tg://user?id=1)"),
            ("[a](HTTP://e.com)", "<a href=\"HTTP://e.com\">a</a>"),
            ("[a](javascript:alert)", "a (javascript:alert)"),
            ("[a](data:text/html,x)", "a (data:text/html,x)"),
            ("[main](src/main.rs)", "main (src/main.rs)"),
            ("[a](https://)", "a (https://)"),
            (
                "<https://e.com>",
                "<a href=\"https://e.com\">https://e.com</a>",
            ),
            (
                "[](https://e.com)",
                "<a href=\"https://e.com\">https://e.com</a>",
            ),
            ("<me@e.com>", "me@e.com"),
            (
                "![logo](https://e.com/x.png)",
                "[image: <a href=\"https://e.com/x.png\">logo</a>]",
            ),
            ("![logo](x.png)", "[image: logo] (x.png)"),
            (
                "[![logo](x.png)](https://e.com)",
                "<a href=\"https://e.com\">[image: logo]</a>",
            ),
        ] {
            assert_eq!(one(markdown), expected, "{markdown}");
        }
        let long = format!("[a](https://e.com/{})", "x".repeat(URL_MAX_BYTES));
        assert!(one(&long).starts_with("a (https://e.com/"));
    }

    #[test]
    fn blocks_degrade_to_readable_text() {
        assert_eq!(one("## Notes\n\ntext\nmore"), "<b>Notes</b>\n\ntext\nmore");
        assert_eq!(
            one("intro\n\n- a\n  1. b\n  2. c\n- [x] d\n\nend"),
            "intro\n\n- a\n  1. b\n  2. c\n- [x] d\n\nend"
        );
        assert_eq!(one("- a\n\n- b"), "- a\n- b");
        assert_eq!(one("3. a\n4. b"), "3. a\n4. b");
        assert_eq!(one("a\n\n---\n\nb"), "a\n\n---\n\nb");
        assert_eq!(
            one("> a\n>\n> > b\n\nc"),
            "<blockquote>a\n\nb</blockquote>\n\nc"
        );
        assert_eq!(one("- a\n  ```\n  x\n  ```\n- b"), "- a\n<pre>x</pre>\n- b");
    }

    #[test]
    fn fences_keep_a_plain_language_name() {
        assert_eq!(
            one("```rust,ignore\nlet a = &b;\n\n  x\n```"),
            "<pre><code class=\"language-rust\">let a = &amp;b;\n\n  x</code></pre>"
        );
        assert_eq!(one("```\\\"><b>\nx\n```"), "<pre>x</pre>");
        assert_eq!(one("    indented"), "<pre>indented</pre>");
    }

    #[test]
    fn tables_become_aligned_preformatted_text() {
        assert_eq!(
            one("| name | v |\n|---|---|\n| **a** | [d](https://e.com) |\n| b&c | `2` |"),
            "<pre>name | v\n-----+------------------\na    | d (https://e.com)\nb&amp;c  | 2</pre>"
        );
    }

    #[test]
    fn nothing_to_show_gives_no_chunks() {
        for markdown in ["", "  \n\n", "```\n```", "```\n\n \n```", "\u{1}"] {
            assert_eq!(render(markdown), vec![], "{markdown:?}");
        }
    }

    #[test]
    fn a_message_at_the_limit_is_not_split() {
        // The limit is on decoded text: escapes and tags do not count.
        assert_eq!(check(&"&".repeat(4096), 4096).len(), 1);
        assert_eq!(check(&format!("**{}**", "a".repeat(4096)), 4096).len(), 1);
        assert_eq!(check(&"a".repeat(4097), 4096).len(), 2);
        // Two units each.
        assert_eq!(check(&"\u{1f600}".repeat(2048), 4096).len(), 1);
        assert_eq!(check(&"\u{1f600}".repeat(2049), 4096).len(), 2);
    }

    #[test]
    fn hard_splits_keep_surrogate_pairs_whole() {
        for prefix in ["", "a"] {
            let text = prefix.to_string() + &"\u{1f600}".repeat(200);
            let chunks = check(&text, 45);
            assert!(chunks.len() > 5);
            assert_eq!(joined(&chunks, ""), text);
        }
    }

    #[test]
    fn nested_formatting_is_reopened_after_a_split() {
        let words = ["word"; 30].join(" ");
        let chunks = check(
            &format!("> **bold *both {words}* [link {words}](https://e.com/?a&b)**"),
            60,
        );
        assert!(chunks.len() > 4);
        assert!(
            chunks[1].html.starts_with("<blockquote><b><i>word"),
            "{chunks:?}"
        );
        assert!(
            chunks
                .last()
                .unwrap()
                .html
                .starts_with("<blockquote><a href=\"https://e.com/?a&amp;b\"><b>word"),
            "{chunks:?}"
        );
    }

    #[test]
    fn long_code_splits_on_lines_and_loses_nothing() {
        let code: String = (0..60)
            .map(|n| {
                format!(
                    "    let x{n} = \"<&>\";\n{}",
                    if n % 7 == 0 { "\n" } else { "" }
                )
            })
            .collect();
        let chunks = check(&format!("intro\n\n```rust\n{code}```\n\nend"), 200);
        assert!(chunks.len() > 5);
        for chunk in &chunks[1..chunks.len() - 1] {
            assert!(
                chunk
                    .html
                    .starts_with("<pre><code class=\"language-rust\">"),
                "{chunk:?}"
            );
            assert!(chunk.html.contains("</code></pre>\n("), "{chunk:?}");
        }
        let all = joined(&chunks, "\n");
        for line in code.lines().filter(|line| !line.is_empty()) {
            assert!(all.lines().any(|l| l == line), "{line:?} missing");
        }
        // A line with no break keeps its spaces at a hard cut.
        let line = "a  b ".repeat(50) + "end";
        assert_eq!(joined(&check(&format!("```\n{line}\n```"), 50), ""), line);
    }

    #[test]
    fn splits_prefer_paragraphs_then_lines() {
        let texts = |markdown: &str| -> Vec<String> {
            check(markdown, 40)
                .into_iter()
                .map(|chunk| chunk.plain)
                .collect()
        };
        assert_eq!(
            texts("first paragraph\n\nsecond\nparagraph here"),
            ["first paragraph\n\nsecond\nparagraph here"]
        );
        assert_eq!(
            texts("the first paragraph\n\nsecond\nparagraph here"),
            [
                "the first paragraph\n(1/2)",
                "second\nparagraph here\n(2/2)"
            ]
        );
        assert_eq!(
            texts("the first long line\nsecond line of it all"),
            ["the first long line\n(1/2)", "second line of it all\n(2/2)"]
        );
        // A block that fits on its own is moved whole, blank line included.
        assert_eq!(
            texts("the first whole paragraph\n\n```\nab\n\ncd\n\nefghijklm\n```"),
            [
                "the first whole paragraph\n(1/2)",
                "ab\n\ncd\n\nefghijklm\n(2/2)"
            ]
        );
        // A full window right before a separator uses it.
        let (a, b) = ("a".repeat(28), "b".repeat(28));
        assert_eq!(
            texts(&format!("{a}\n\n{b}")),
            [format!("{a}\n(1/2)"), format!("{b}\n(2/2)")]
        );
    }

    #[test]
    fn plain_text_keeps_link_targets_while_they_fit() {
        let chunks = render("**see** [docs](https://e.com/a) & <https://e.com>");
        assert_eq!(
            chunks[0].plain,
            "see docs (https://e.com/a) & https://e.com"
        );
        let url = format!("https://e.com/{}", "x".repeat(100));
        assert_eq!(check(&format!("[docs]({url})"), 50)[0].plain, "docs");
    }

    #[test]
    fn every_chunk_is_balanced_at_every_limit() {
        let row = "| **a** | `b<c` | \u{1f600} [l](https://e.com?a=1&b=\"2\") |\n";
        let inputs = [
            format!("| h | i | j |\n|---|---|---|\n{}", row.repeat(8)),
            "# T `c` *i*\n\n> q **b *i ~~s [l](https://e.com) `c` s~~ i* b**\n> - x\n>   ```py\n>   a<b\n\n>   c\n>   ```\n\nend & <b>raw</b>".to_string(),
            "**unclosed *nesting ~~of `everything\n\n<a href=\"x\">&lt;&#60;&nbsp; </pre>".to_string(),
            "- **a\n  b**\n  - *c*\n    > d\n    > \n    > e\n\n  para\n- ![i](x) ![](https://e.com/i.png)\n\n1. z".repeat(3),
            "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}**\u{1f600}\u{1f600}** e\u{301} ".repeat(20),
            "```rust\nfn a() { \"&\" }\n\n\n\n\n```\n".repeat(6) + "~~~\nunclosed fence <",
            "> ".repeat(50) + "deep",
            "a\r\nb\tc\u{0}\u{7f} \n\n\n\n".repeat(10),
        ];
        for input in &inputs {
            for limit in 32..140 {
                check(input, limit);
            }
            check(input, MESSAGE_MAX_UTF16);
        }
    }
}
