//! Markdown to Telegram's HTML subset, chunked to its message limit.
//!
//! Rendering goes through plain text plus styled spans, and tags are only
//! written once a chunk's text is fixed. That way the limit is measured on
//! what Telegram counts, the text after entity parsing, and a split cannot
//! land inside a tag or entity or leave one open.

use std::net::Ipv6Addr;
use std::rc::Rc;

use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag as Md, TagEnd};

/// Telegram's limit for one message, after entity parsing. The API says
/// "characters" without a unit; UTF-16 units, which it uses for entity
/// offsets, never count less than code points, so they satisfy either reading.
pub const MESSAGE_MAX_UTF16: usize = 4096;

/// Telegram refuses a message whose text is longer than this before parsing,
/// markup included.
const HTML_MAX_BYTES: usize = 32 * 1024;

/// The most one input may render to, link targets included and escaping not.
/// It is about 128 full messages of ASCII, far past any reply worth reading
/// in a chat; it exists because a small input can expand without bound.
const OUTPUT_MAX_BYTES: usize = 512 * 1024;

/// Ends output cut at [`OUTPUT_MAX_BYTES`].
const TRUNCATED: &str = "[truncated: the text is too long]";

/// Deeper list items are indented like this many levels. Without a cap, the
/// indent alone makes output quadratic in the nesting depth.
const INDENT_DEPTH_MAX: usize = 8;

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
/// chunks, since Telegram refuses an empty message. Past 512 KiB of rendered
/// text the rest is dropped and a note says so.
pub fn render(markdown: &str) -> Vec<Chunk> {
    render_with_limit(markdown, MESSAGE_MAX_UTF16)
}

/// [`render`] with another limit, in UTF-16 units; at least 32 is used.
pub fn render_with_limit(markdown: &str, limit: usize) -> Vec<Chunk> {
    render_doc(markdown).chunks(limit.max(MIN_LIMIT))
}

fn render_doc(markdown: &str) -> Doc {
    let mut options = Options::empty();
    options.insert(Options::ENABLE_STRIKETHROUGH);
    options.insert(Options::ENABLE_TABLES);
    options.insert(Options::ENABLE_TASKLISTS);
    let mut renderer = Renderer::default();
    for event in Parser::new_ext(markdown, options) {
        renderer.event(event);
        if renderer.truncated {
            break;
        }
    }
    renderer.finish()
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
        escape_char(c, out);
    }
}

fn escape_char(c: char, out: &mut String) {
    match c {
        '&' => out.push_str("&amp;"),
        '<' => out.push_str("&lt;"),
        '>' => out.push_str("&gt;"),
        '"' => out.push_str("&quot;"),
        _ => out.push(c),
    }
}

fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

/// Whether Telegram would refuse `text` as empty. Besides whitespace that
/// covers what its server removes, replaces with a space or ignores.
fn is_blank(text: &str) -> bool {
    text.chars().all(is_blank_char)
}

fn is_blank_char(c: char) -> bool {
    c.is_whitespace()
        || c.is_control()
        || matches!(
            c,
            '\u{30a}'
                | '\u{333}'
                | '\u{33f}'
                | '\u{180e}'
                | '\u{200b}'..='\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2800}'
                | '\u{feff}'
                | '\u{fffc}'
                | '\u{e0000}'..='\u{e007f}'
        )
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
        let end = self.text.trim_end().len();
        let ranges = if is_blank(&self.text) {
            Vec::new()
        } else if utf16_len(&self.text[..end]) <= limit
            && self.html_within(0, end, HTML_MAX_BYTES).1 == end
        {
            vec![(0, end)]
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
                    html: self.html_within(start, end, usize::MAX).0 + &marker,
                    plain,
                }
            })
            .collect()
    }

    /// Byte ranges of at most `budget` UTF-16 units each, whose HTML leaves
    /// room for a marker too. Blank ones are dropped.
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
            // Never zero: one character fits with the longest URL around it,
            // even if all of that is escaped.
            let html_budget = HTML_MAX_BYTES - MARKER_RESERVE;
            let window = self.html_within(start, start + window, html_budget).1 - start;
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
            if !is_blank(kept) {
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

    /// The HTML of a byte range, stopping before it exceeds `budget` bytes,
    /// and the offset where it stopped. Any shorter range has shorter HTML.
    fn html_within(&self, start: usize, end: usize, budget: usize) -> (String, usize) {
        let mut out = String::new();
        let mut open: &[Tag] = &[];
        let mut stop = start;
        'pieces: for (text, tags) in self.pieces(start, end) {
            let shared = open.iter().zip(tags).take_while(|(a, b)| a == b).count();
            for tag in open[shared..].iter().rev() {
                out.push_str(tag.close());
            }
            for tag in &tags[shared..] {
                tag.open(&mut out);
            }
            open = tags;
            let closing: usize = tags.iter().map(|tag| tag.close().len()).sum();
            for c in text.chars() {
                let before = out.len();
                escape_char(c, &mut out);
                if out.len() + closing > budget {
                    out.truncate(before);
                    break 'pieces;
                }
                stop += c.len_utf8();
            }
        }
        for tag in open.iter().rev() {
            out.push_str(tag.close());
        }
        (out, stop)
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

/// Whether a link's text already is its URL, give or take blanks.
pub(crate) fn is_label(text: &str, url: &str) -> bool {
    text.trim_matches(is_blank_char) == url
}

fn append_url(out: &mut String, link: Option<(Rc<str>, usize)>) {
    if let Some((url, start)) = link
        && !is_label(&out[start..], &url)
    {
        out.push_str(&format!(" ({url})"));
    }
}

/// Whether `url` may become a link. Only web links do: `tg://` can trigger
/// in-app actions and mentions, which agent output must not. Anything else is
/// shown as text, and so is a web link Telegram would silently drop, such as
/// one to `localhost`, since its URL would be lost.
fn is_linkable(url: &str) -> bool {
    let Some((scheme, rest)) = url.split_once("://") else {
        return false;
    };
    ["http", "https"]
        .iter()
        .any(|allowed| scheme.eq_ignore_ascii_case(allowed))
        && has_linkable_host(rest)
        && url.len() <= URL_MAX_BYTES
        && !url.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Telegram's rule for the host and port of a link: a dot or an IPv6 literal,
/// and a real port number if any. `rest` is the URL after its `://`.
fn has_linkable_host(rest: &str) -> bool {
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let (host, port) = match host.rsplit_once(':') {
        Some((host, port)) if !port.contains(']') => (host, Some(port)),
        _ => (host, None),
    };
    let address = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
    let named = match address {
        Some(address) => address.parse::<Ipv6Addr>().is_ok(),
        None => host.contains('.') && host != ".",
    };
    named && port.is_none_or(|port| port.parse::<u16>().is_ok_and(|port| port > 0))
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
    /// The open code or HTML block and its style, held back to trim its final
    /// newline.
    block: Option<(String, Option<Tag>)>,
    /// The open table's rows; while set, text goes to the last cell.
    table: Option<Vec<Vec<String>>>,
    /// Bytes spent of [`OUTPUT_MAX_BYTES`].
    used: usize,
    /// The part of `used` that is in `block` or `table`, which is spent again
    /// when those are written out.
    held: usize,
    /// Set once something did not fit. Rendering stops there.
    truncated: bool,
}

impl Renderer {
    /// Spend the output budget on `text`, returning the part that fits.
    fn admit<'a>(&mut self, text: &'a str) -> &'a str {
        let mut len = text.len();
        let room = OUTPUT_MAX_BYTES - self.used;
        let mut spent = len;
        if len > room {
            self.truncated = true;
            spent = room;
            len = room;
            while !text.is_char_boundary(len) {
                len -= 1;
            }
        }
        self.used += spent;
        if self.block.is_some() || self.table.is_some() {
            self.held += spent;
        }
        &text[..len]
    }

    /// Return the budget of a held block that is about to be written out.
    fn release(&mut self) {
        self.used -= std::mem::take(&mut self.held);
    }

    fn finish(mut self) -> Doc {
        if self.truncated {
            self.end_table();
            self.end_held_block();
            self.doc.push(&format!("\n\n{TRUNCATED}"), Vec::new());
        }
        self.doc
    }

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
            let newlines = "\n".repeat(newlines);
            let newlines = self.admit(&newlines);
            self.doc.push(newlines, tags);
        }
    }

    fn push(&mut self, text: &str, code: Option<Tag>) {
        // Telegram drops carriage returns and other control characters.
        let text: String = text
            .chars()
            .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
            .collect();
        if self.table.is_some() {
            let text = text.replace('\n', " ");
            let text = self.admit(&text);
            if let Some(cell) = self.cell() {
                cell.push_str(text);
            }
            return;
        }
        self.flush();
        let tags = self.tags(code);
        let text = self.admit(&text);
        self.doc.push(text, tags);
    }

    fn push_or_hold(&mut self, text: &str) {
        if self.block.is_none() {
            return self.push(text, None);
        }
        let text = self.admit(text);
        if let Some((block, _)) = &mut self.block {
            block.push_str(text);
        }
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
        // A preformatted table cannot hold links.
        let linkable = self.table.is_none() && is_linkable(url);
        if linkable {
            self.admit(url);
        }
        self.links.push(Link {
            url: url.into(),
            linkable,
            start,
        });
    }

    fn end_link(&mut self, suffix: &str) {
        let Some(start) = self.links.last().map(|link| link.start) else {
            return;
        };
        let label = match self.cell() {
            Some(cell) => &cell[start..],
            None => &self.doc.text[start..],
        };
        // Telegram drops a link with nothing to tap.
        if is_blank(label) {
            let url = self.links[self.links.len() - 1].url.clone();
            self.push(&url, None);
        }
        let linked = self.links.iter().any(|link| link.linkable);
        let link = self.links.pop();
        let sink = match self.cell() {
            Some(cell) => cell.as_str(),
            None => self.doc.text.as_str(),
        };
        let named = link
            .as_ref()
            .is_some_and(|link| !is_label(&sink[start..], &link.url));
        self.push(suffix, None);
        if let Some(link) = link
            && !linked
            && named
        {
            self.push(&format!(" ({})", link.url), None);
        }
    }

    fn end_held_block(&mut self) {
        let Some((text, style)) = self.block.take() else {
            return;
        };
        self.release();
        self.push(text.trim_end_matches('\n'), style);
    }

    fn end_table(&mut self) {
        let Some(rows) = self.table.take() else {
            return;
        };
        self.release();
        let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
        let mut widths = vec![0; columns];
        for row in &rows {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = cell.chars().count().min(COLUMN_PAD_MAX).max(*width);
            }
        }
        // Padding can outweigh the cells many times over, so the budget is
        // checked per cell. The finished text is then spent by `push`.
        let room = OUTPUT_MAX_BYTES - self.used;
        let mut text = String::new();
        'rows: for (index, row) in rows.iter().enumerate() {
            if index > 0 {
                text.push('\n');
            }
            let start = text.len();
            for (column, (cell, width)) in row.iter().zip(&widths).enumerate() {
                if text.len() > room {
                    break 'rows;
                }
                let separator = if column > 0 { " | " } else { "" };
                text.push_str(&format!("{separator}{cell:<width$}"));
            }
            text.truncate(start + text[start..].trim_end().len());
            if index == 0 {
                text.push('\n');
                for (column, width) in widths.iter().enumerate() {
                    if text.len() > room {
                        break 'rows;
                    }
                    let separator = if column > 0 { "-+-" } else { "" };
                    text.push_str(separator);
                    text.push_str(&"-".repeat(*width));
                }
            }
        }
        self.push(&text, Some(Tag::Pre(None)));
    }

    fn event(&mut self, event: Event<'_>) {
        match event {
            Event::Start(tag) => self.start(tag),
            Event::End(tag) => self.end(tag),
            Event::Text(text) => self.push_or_hold(&text),
            Event::Code(code) => self.push(&code.replace('\n', " "), Some(Tag::Code)),
            // Shown literally: dropping it would silently turn prose such as
            // `Vec<String>` into something else.
            Event::Html(html) => self.push_or_hold(&html),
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
                let style = match tag {
                    Md::CodeBlock(CodeBlockKind::Fenced(info)) => Some(Tag::Pre(language(&info))),
                    Md::CodeBlock(CodeBlockKind::Indented) => Some(Tag::Pre(None)),
                    _ => None,
                };
                self.block = Some((String::new(), style));
            }
            Md::List(first) => self.lists.push(first),
            Md::Item => {
                if self.pending == 0 && !self.doc.text.ends_with('\n') {
                    self.pending = 1;
                }
                let indent = "  ".repeat(self.lists.len().saturating_sub(1).min(INDENT_DEPTH_MAX));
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
                // An empty cell still costs a separator, and the parser adds
                // empty cells to rows that lack some.
                self.admit(" | ");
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
            TagEnd::CodeBlock | TagEnd::HtmlBlock => {
                self.end_held_block();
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
            assert!(chunk.html.len() <= HTML_MAX_BYTES, "{}", chunk.html.len());
            assert!(!is_blank(&text));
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
    fn a_link_with_a_blank_label_shows_its_url() {
        let url = "https://e.com";
        for label in ["", " ", "\u{200b}", "&nbsp;"] {
            let markdown = format!("see [{label}]({url})");
            let html = one(&markdown);
            assert!(html.contains(&format!("{url}</a>")), "{label:?}: {html}");
            let plain = &render(&markdown)[0].plain;
            assert_eq!(plain.matches(url).count(), 1, "{label:?}: {plain}");
            assert_eq!(crate::transport::html_to_text(&html, true), *plain);

            let unsafe_link = one(&format!("[{label}](tg://user?id=1)"));
            assert_eq!(unsafe_link.matches("tg://").count(), 1, "{unsafe_link}");
            assert!(!unsafe_link.contains("<a"), "{unsafe_link}");
        }
        assert!(one(&format!("![ ]({url})")).ends_with(&format!("{url}</a>]")));
    }

    #[test]
    fn links_telegram_would_drop_keep_their_url() {
        for url in [
            "http://localhost:5173/",
            "http://localhost/a.b",
            "http://localhost?a.b",
            "http://localhost#a.b",
            "http://me.x@localhost:80/",
            "http://user:p.w@build",
            "http://[::zz]/",
            "http://e.com:0/",
            "http://e.com:99999/",
            "http://./",
        ] {
            let expected = format!("preview ({url})");
            assert_eq!(one(&format!("[preview]({url})")), expected);
        }
        for url in [
            "http://127.0.0.1:5173/",
            "http://[::1]:5173/",
            "http://[2001:db8::1]",
            "https://user:pw@e.com:8443/x",
            "https://e.com?a@b:c",
        ] {
            let expected = format!("<a href=\"{url}\">preview</a>");
            assert_eq!(one(&format!("[preview]({url})")), expected);
        }
    }

    #[test]
    fn list_indent_stops_growing_with_depth() {
        // Nine levels are indented in full.
        let nested: Vec<String> = (0..11).map(|n| "  ".repeat(n) + "- x").collect();
        let shown: Vec<String> = (0..11_usize)
            .map(|n| "  ".repeat(n.min(8)) + "- x")
            .collect();
        assert_eq!(one(&nested.join("\n")), shown.join("\n"));
        let chunks = check(&("- ".repeat(2000) + "x"), 4096);
        assert!(chunks.len() < 12, "{}", chunks.len());
    }

    /// Everything rendered, and whether it ends in the truncation note.
    fn bounded(markdown: &str) -> bool {
        let doc = render_doc(markdown);
        assert!(doc.text.len() <= OUTPUT_MAX_BYTES + TRUNCATED.len() + 2);
        assert_eq!(render_doc(markdown).text, doc.text);
        doc.text.ends_with(TRUNCATED)
    }

    #[test]
    fn output_is_bounded_with_a_note() {
        let over = OUTPUT_MAX_BYTES + 1;
        let columns = 600;
        // Rows of one cell, which the parser fills up to the header's width.
        let sparse = format!(
            "{}\n{}\n{}",
            "|a".repeat(columns),
            "|-".repeat(columns),
            "|b\n".repeat(400)
        );
        // Little text, but every cell is padded to the widest.
        let padded = format!(
            "{}\n{}\n{}",
            format!("|{}", "w".repeat(30)).repeat(columns),
            "|-".repeat(columns),
            ("|b".repeat(columns) + "\n").repeat(40)
        );
        let links = format!("[x](https://e.com/{}) ", "u".repeat(2000)).repeat(300);
        for (name, markdown) in [
            ("text", "a".repeat(over)),
            ("multibyte", "\u{20ac}".repeat(over / 3 + 1)),
            (
                "code",
                format!("```rust\n{}\n```", "a\n".repeat(over / 2 + 1)),
            ),
            ("html", format!("<div>\n{}", "a\n".repeat(over / 2 + 1))),
            ("lists", ("- ".repeat(50) + "x\n\n").repeat(1000)),
            ("sparse table", sparse),
            ("padded table", padded),
            ("links", links),
        ] {
            assert!(bounded(&markdown), "{name}");
        }
        assert!(!bounded(&"a".repeat(OUTPUT_MAX_BYTES)));
        // A block is held back before it is written, which must not count
        // twice.
        assert!(!bounded(&format!(
            "```\n{}\n```",
            "a".repeat(OUTPUT_MAX_BYTES - 1)
        )));
    }

    #[test]
    fn a_truncated_block_is_valid_and_shows_the_note() {
        let code = format!("```rust\n{}\n```\n\nend", "a\n".repeat(OUTPUT_MAX_BYTES));
        let chunks = check(&code, 4096);
        let last = &chunks.last().unwrap().html;
        assert!(
            last.contains(&format!("</code></pre>\n\n{TRUNCATED}\n(")),
            "{last}"
        );
        assert!(!last.contains("end"));
    }

    #[test]
    fn html_bytes_are_bounded_too() {
        // The text of each fits one message.
        let url = format!("https://e.com/{}", "u".repeat(1000));
        let quotes = format!("https://e.com/{}", "\"".repeat(2000));
        for markdown in [
            format!("[x]({url}) ").repeat(100),
            format!("> **[x]({quotes})** [y]({url})\n").repeat(20),
            "`\"` ".repeat(2000),
        ] {
            let chunks = check(&markdown, 4096);
            assert!(chunks.len() > 1);
        }
        let chunks = check(&format!("[x]({url}) ").repeat(100), 4096);
        let links: usize = chunks.iter().map(|c| c.html.matches("<a ").count()).sum();
        assert_eq!(links, 100);
        assert_eq!(chunks.len(), 4);
        // Exactly at the limit, and one over.
        for over in 0..12 {
            let pad = "a".repeat(HTML_MAX_BYTES % 6 + over);
            let text = "\"".repeat(HTML_MAX_BYTES / 6) + &pad;
            let expected = if over == 0 { 1 } else { 2 };
            assert_eq!(check(&text, 10_000).len(), expected, "{over}");
        }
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
        for blank in [
            '\u{2800}',
            '\u{180e}',
            '\u{fffc}',
            '\u{202e}',
            '\u{200b}',
            '\u{feff}',
            '\u{a0}',
            '\u{e0020}',
        ] {
            for markdown in [format!("{blank}"), format!("# {blank}\n\n`{blank}`")] {
                assert_eq!(render(&markdown), vec![], "{markdown:?}");
            }
            assert_eq!(render(&format!("{blank}a")).len(), 1);
        }
        // Nor is a blank stretch sent as a message of its own.
        let chunks = check(&format!("a\n\n{}\n\nb", "\u{2800}".repeat(100)), 40);
        assert_eq!(chunks.len(), 2);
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
