//! The text the Embedder embeds for a Search Entity: the manifest's index
//! text, built as the bench harness built it (`path_title_desc_params` and
//! `bounded_provider_path_title_desc_fields` in coral-benchmarks
//! `tools/universal-search/prototype-semantic`). A change here changes the
//! vectors without a new Embedder revision, so it keeps the harness's rules.

use std::collections::{BTreeMap, HashSet};

use coral_catalog::DeclarationIndexEntry;
use coral_embed::{Embed, EmbedError, IndexText, MANIFEST};

use crate::types::EntityKind;

/// The most field names one Search Entity's text holds, as in the harness.
const FIELD_NAMES_CAP: usize = 100;

/// The most distinct 2xx success-output leaf names appended after input names
/// for Provider Tools whose baseline text exceeds [`MANIFEST`]'s token limit.
const SUCCESS_OUTPUT_FIELD_CAP: usize = 16;

/// Content tokens available inside the model's token window after reserving
/// the two special tokens (`[CLS]` and `[SEP]`).
const CONTENT_TOKEN_LIMIT: usize = MANIFEST.max_tokens.saturating_sub(2);

/// Content tokens reserved at the tail of a shaped Provider Tool's index text
/// for its bounded field names.
const TAIL_FIELD_TOKEN_RESERVE: usize = 96;

/// Whether the shipped [`MANIFEST`] shapes Provider Tools whose baseline text
/// exceeds its token limit.
pub(crate) const fn shapes_long_provider_tools() -> bool {
    match MANIFEST.index_text {
        IndexText::PathTitleDescriptionParameterNames => false,
        IndexText::BoundedProviderPathTitleDescriptionFieldNames => true,
    }
}

/// The words of the leaf name of each declaration path in `paths`, in
/// order, each distinct name once and at most [`FIELD_NAMES_CAP`] of them,
/// joined by spaces. `input.body.incident_id` gives `incident id`. The
/// caller picks the paths: a Provider Tool gives those of its input and its
/// result, as the harness did, and an Authored Tool those of its input. A
/// path with a segment that is not an identifier, such as `[key]` or a
/// number, gives nothing.
pub(crate) fn field_names<'a>(paths: impl IntoIterator<Item = &'a str>) -> String {
    let mut names: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for path in paths {
        if push_distinct_leaf_name(path, &mut names, &mut seen) && names.len() >= FIELD_NAMES_CAP {
            break;
        }
    }
    names.join(" ")
}

/// Formats bounded field names for a Provider Tool whose baseline text exceeds
/// [`MANIFEST`]'s token limit: all distinct segmented `input.*` (`input.` /
/// `input[`) leaf names in [`coral_catalog::DeclarationPath`] order up to
/// [`FIELD_NAMES_CAP`], followed by up to [`SUCCESS_OUTPUT_FIELD_CAP`] new
/// distinct segmented `result.*` leaf names (within [`FIELD_NAMES_CAP`] total)
/// where [`DeclarationIndexEntry::is_success_output`] holds, excluding
/// synthetic roots `result.data` and `result.data.structuredContent` (with
/// optional `[]`), sorted shallow-first by `(dot_depth, lexicographic_path)`.
pub(crate) fn bounded_provider_field_names(entries: &[DeclarationIndexEntry]) -> String {
    bounded_field_names_from_paths(
        entries
            .iter()
            .map(|entry| (entry.path().as_str(), entry.is_success_output())),
    )
}

fn bounded_field_names_from_paths<'a>(
    entries: impl IntoIterator<Item = (&'a str, bool)>,
) -> String {
    let mut names: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut result_paths: Vec<&'a str> = Vec::new();

    for (path, is_success_output) in entries {
        if path.starts_with("input.") || path.starts_with("input[") {
            if names.len() < FIELD_NAMES_CAP {
                push_distinct_leaf_name(path, &mut names, &mut seen);
            }
        } else if is_success_output
            && (path.starts_with("result.") || path.starts_with("result["))
            && !is_synthetic_result_root(path)
        {
            result_paths.push(path);
        }
    }

    if names.len() < FIELD_NAMES_CAP {
        result_paths.sort_unstable_by(|left, right| {
            let left_depth = left.bytes().filter(|&byte| byte == b'.').count();
            let right_depth = right.bytes().filter(|&byte| byte == b'.').count();
            left_depth.cmp(&right_depth).then_with(|| left.cmp(right))
        });

        let mut added_results = 0;
        for path in result_paths {
            if push_distinct_leaf_name(path, &mut names, &mut seen) {
                added_results += 1;
                if added_results >= SUCCESS_OUTPUT_FIELD_CAP || names.len() >= FIELD_NAMES_CAP {
                    break;
                }
            }
        }
    }

    names.join(" ")
}

fn push_distinct_leaf_name(
    path: &str,
    names: &mut Vec<String>,
    seen: &mut HashSet<String>,
) -> bool {
    let Some(leaf) = identifier_path_leaf(path.trim()) else {
        return false;
    };
    let name = segment_words(leaf).join(" ");
    if name.is_empty() || !seen.insert(name.clone()) {
        return false;
    }
    names.push(name);
    true
}

fn is_synthetic_result_root(path: &str) -> bool {
    let stripped = path.strip_suffix("[]").unwrap_or(path);
    matches!(stripped, "result.data" | "result.data.structuredContent")
}

/// Removes documentation boilerplate from a Provider Tool's description copy
/// before embedding: strips closed-list bold appendix sections, fenced code
/// blocks, Markdown pipe tables, Markdown link URLs (keeping anchor text), and
/// bare `http(s)://` URLs. When any pass changes the text, collapses three or
/// more consecutive newlines to two and trims outer whitespace.
pub(crate) fn clean_provider_description(description: &str) -> String {
    let mut current = std::borrow::Cow::Borrowed(description);
    let mut changed = false;

    for pass in [
        strip_bold_appendices,
        strip_fenced_code_blocks,
        strip_markdown_pipe_tables,
        unwrap_markdown_links,
        strip_bare_urls,
    ] {
        if let Some(next) = pass(current.as_ref()) {
            current = std::borrow::Cow::Owned(next);
            changed = true;
        }
    }

    if !changed {
        return description.to_owned();
    }
    collapse_blank_lines_and_trim(current.as_ref())
}

#[derive(Clone, Copy)]
struct ByteSpan {
    start: usize,
    end: usize,
}

impl ByteSpan {
    const fn len(self) -> usize {
        self.end - self.start
    }
}

#[derive(Clone, Copy)]
struct LineSpan {
    start: usize,
    end: usize,
    next: usize,
    has_newline: bool,
}

impl LineSpan {
    fn content(self, text: &str) -> &str {
        text.get(self.start..self.end).unwrap_or_default()
    }

    fn with_newline(self, text: &str) -> &str {
        text.get(self.start..self.next).unwrap_or_default()
    }
}

fn finish_rewritten(output: Option<String>, text: &str, copied_until: usize) -> Option<String> {
    let mut out = output?;
    out.push_str(text.get(copied_until..).unwrap_or_default());
    Some(out)
}

fn split_lines(text: &str) -> Vec<LineSpan> {
    let mut lines = Vec::new();
    let bytes = text.as_bytes();
    let mut start = 0;
    while start < bytes.len() {
        let tail = bytes.get(start..).unwrap_or_default();
        if let Some(offset) = tail.iter().position(|&byte| byte == b'\n') {
            let end = start + offset;
            lines.push(LineSpan {
                start,
                end,
                next: end + 1,
                has_newline: true,
            });
            start = end + 1;
        } else {
            lines.push(LineSpan {
                start,
                end: bytes.len(),
                next: bytes.len(),
                has_newline: false,
            });
            break;
        }
    }
    lines
}

/// Matches Python 3 `str.isspace()` / `re` `\s` on every Unicode scalar value.
fn is_python_whitespace(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '\u{001c}'..='\u{001f}')
}

fn trailing_api_doc_start(text: &str) -> Option<usize> {
    const MARKER: &str = "\nAPI method documentation";
    let trimmed = text.trim_end_matches(is_python_whitespace);
    trimmed
        .ends_with(MARKER)
        .then(|| trimmed.len().saturating_sub(MARKER.len()))
}

/// Returns the byte offset inside `line` immediately after the closing `**`
/// when `line` starts a closed-list bold documentation appendix section.
fn match_appendix_heading(line: &str) -> Option<usize> {
    let leading_ws = line
        .bytes()
        .take_while(|&byte| byte == b' ' || byte == b'\t')
        .count();
    let after_stars = line.get(leading_ws..)?.strip_prefix("**")?;
    let body_start = leading_ws + 2;

    if let Some(after_fine) = after_stars.strip_prefix("Fine-grained access tokens") {
        let tail_len = after_fine
            .bytes()
            .take_while(|&byte| byte != b'\n' && byte != b'*')
            .count();
        if after_fine.get(tail_len..)?.starts_with("**") {
            return Some(body_start + "Fine-grained access tokens".len() + tail_len + 2);
        }
        return None;
    }

    for literal in [
        "Signature verification object**",
        "Sample response**",
        "Sample responses**",
        "Sample Response**",
        "Sample Responses**",
        "Rate limits**",
        "Scopes**",
        "Scopes:**",
        "[Permissions](#permissions) required**",
        "[Permissions](#permissions) required:**",
    ] {
        if after_stars.starts_with(literal) {
            return Some(body_start + literal.len());
        }
    }
    None
}

fn is_stop_heading_line(line: &str) -> bool {
    let trimmed = line.trim_start_matches([' ', '\t']);
    if let Some(after_stars) = trimmed.strip_prefix("**") {
        return after_stars
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_uppercase);
    }
    let hashes = trimmed.bytes().take_while(|&byte| byte == b'#').count();
    (1..=6).contains(&hashes) && matches!(trimmed.as_bytes().get(hashes), Some(b' ' | b'\t'))
}

fn strip_bold_appendices(text: &str) -> Option<String> {
    let lines = split_lines(text);
    let api_doc_start = trailing_api_doc_start(text);
    let mut output: Option<String> = None;
    let mut i = 0;

    while let Some(&line) = lines.get(i) {
        let content = line.content(text);
        let Some(rel_end) = match_appendix_heading(content) else {
            if let Some(out) = output.as_mut() {
                out.push_str(line.with_newline(text));
            }
            i += 1;
            continue;
        };

        let out = output.get_or_insert_with(|| {
            let mut buffer = String::with_capacity(text.len());
            buffer.push_str(text.get(..line.start).unwrap_or_default());
            buffer
        });
        let after_stars = line.start + rel_end;
        let api_stop = api_doc_start.filter(|&pos| pos >= after_stars);

        let mut heading_stop: Option<(usize, usize)> = None;
        let mut j = i + 1;
        while let Some(&candidate) = lines.get(j) {
            if api_stop.is_some_and(|api_pos| candidate.start > api_pos) {
                break;
            }
            if is_stop_heading_line(candidate.content(text)) {
                heading_stop = Some((j, candidate.start));
                break;
            }
            j += 1;
        }

        match (heading_stop, api_stop) {
            (Some((next_idx, heading_pos)), Some(api_pos)) if heading_pos <= api_pos => {
                i = next_idx;
            }
            (Some((next_idx, _)), None) => {
                i = next_idx;
            }
            (_, Some(api_pos)) => {
                out.push_str(text.get(api_pos..).unwrap_or_default());
                break;
            }
            (None, None) => break,
        }
    }

    output
}

fn closing_fence_info(line: &str) -> Option<(u8, usize)> {
    let trimmed = line.trim_matches([' ', '\t']);
    let &first = trimmed.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    if trimmed.len() >= 3 && trimmed.bytes().all(|byte| byte == first) {
        Some((first, trimmed.len()))
    } else {
        None
    }
}

struct ClosingFenceCursor {
    cursor: usize,
    lines: Vec<ByteSpan>,
}

struct FenceIndex {
    closing_backticks: BTreeMap<usize, ClosingFenceCursor>,
    closing_tildes: BTreeMap<usize, ClosingFenceCursor>,
    backtick_runs: Vec<ByteSpan>,
}

impl FenceIndex {
    fn build(text: &str) -> Self {
        let bytes = text.as_bytes();
        let lines = split_lines(text);

        let mut closing_backticks: BTreeMap<usize, ClosingFenceCursor> = BTreeMap::new();
        let mut closing_tildes: BTreeMap<usize, ClosingFenceCursor> = BTreeMap::new();
        for &line in &lines {
            if let Some((fence_byte, len)) = closing_fence_info(line.content(text)) {
                let target = if fence_byte == b'`' {
                    &mut closing_backticks
                } else {
                    &mut closing_tildes
                };
                target
                    .entry(len)
                    .or_insert_with(|| ClosingFenceCursor {
                        cursor: 0,
                        lines: Vec::new(),
                    })
                    .lines
                    .push(ByteSpan {
                        start: line.start,
                        end: line.end,
                    });
            }
        }

        let mut backtick_runs: Vec<ByteSpan> = Vec::new();
        let mut scan = 0;
        while scan < bytes.len() {
            let tail = bytes.get(scan..).unwrap_or_default();
            let Some(offset) = tail.iter().position(|&byte| byte == b'`') else {
                break;
            };
            let run_start = scan + offset;
            let run_len = bytes
                .get(run_start..)
                .unwrap_or_default()
                .iter()
                .take_while(|&&byte| byte == b'`')
                .count();
            let run_end = run_start + run_len;
            backtick_runs.push(ByteSpan {
                start: run_start,
                end: run_end,
            });
            scan = run_end;
        }

        Self {
            closing_backticks,
            closing_tildes,
            backtick_runs,
        }
    }

    /// Finds the earliest matching closing fence line for an opening fence of
    /// length `fence_len`, trying lengths `<= fence_len` from longest to
    /// shortest to match greedy backreference backtracking. Monotonic cursors
    /// prune exhausted lengths permanently because `open_nl` strictly increases
    /// across the forward scan.
    fn find_multiline_close(
        &mut self,
        bytes: &[u8],
        fence_byte: u8,
        fence_len: usize,
        run_end: usize,
    ) -> Option<usize> {
        let nl_offset = bytes
            .get(run_end..)
            .unwrap_or_default()
            .iter()
            .position(|&candidate| candidate == b'\n')?;
        let open_nl = run_end + nl_offset;
        let map = if fence_byte == b'`' {
            &mut self.closing_backticks
        } else {
            &mut self.closing_tildes
        };
        while let Some((&close_len, _)) = map.range(..=fence_len).next_back() {
            let Some(entry) = map.get_mut(&close_len) else {
                break;
            };
            while entry
                .lines
                .get(entry.cursor)
                .is_some_and(|span| span.start <= open_nl + 1)
            {
                entry.cursor += 1;
            }
            if let Some(span) = entry.lines.get(entry.cursor) {
                return Some(span.end);
            }
            map.remove(&close_len);
        }
        None
    }

    fn find_inline_backtick_close(
        &self,
        bt_cursor: &mut usize,
        ws_end: usize,
        fence_len: usize,
        run_end: usize,
    ) -> Option<usize> {
        while self
            .backtick_runs
            .get(*bt_cursor)
            .is_some_and(|span| span.start < ws_end)
        {
            *bt_cursor += 1;
        }
        if self
            .backtick_runs
            .get(*bt_cursor)
            .is_none_or(|span| span.start != ws_end)
        {
            return None;
        }
        if let Some(next_span) = self.backtick_runs.get(*bt_cursor + 1)
            && next_span.len() >= 3
        {
            return Some(next_span.end);
        }
        (fence_len >= 6).then_some(run_end)
    }
}

fn strip_fenced_code_blocks(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut index = FenceIndex::build(text);

    let mut output: Option<String> = None;
    let mut copied_until = 0;
    let mut pos = 0;
    let mut bt_cursor = 0;

    while pos < bytes.len() {
        let Some(&byte) = bytes.get(pos) else {
            break;
        };
        if !matches!(byte, b' ' | b'\t' | b'`' | b'~') {
            let tail = bytes.get(pos..).unwrap_or_default();
            if let Some(offset) = tail
                .iter()
                .position(|&candidate| matches!(candidate, b' ' | b'\t' | b'`' | b'~'))
            {
                pos += offset;
            } else {
                break;
            }
            continue;
        }

        let at_line_start = pos == 0 || bytes.get(pos - 1) == Some(&b'\n');
        let ws_len = bytes
            .get(pos..)
            .unwrap_or_default()
            .iter()
            .take_while(|&&candidate| candidate == b' ' || candidate == b'\t')
            .count();
        let ws_end = pos + ws_len;

        let Some(&fence_byte @ (b'`' | b'~')) = bytes.get(ws_end) else {
            pos = if ws_end > pos { ws_end } else { pos + 1 };
            continue;
        };
        let fence_len = bytes
            .get(ws_end..)
            .unwrap_or_default()
            .iter()
            .take_while(|&&candidate| candidate == fence_byte)
            .count();
        let run_end = ws_end + fence_len;

        let matched_end = if fence_len >= 3 {
            let multiline = at_line_start
                .then(|| index.find_multiline_close(bytes, fence_byte, fence_len, run_end))
                .flatten();
            multiline.or_else(|| {
                (fence_byte == b'`')
                    .then(|| {
                        index.find_inline_backtick_close(&mut bt_cursor, ws_end, fence_len, run_end)
                    })
                    .flatten()
            })
        } else {
            None
        };

        if let Some(end) = matched_end {
            let out = output.get_or_insert_with(|| String::with_capacity(text.len()));
            out.push_str(text.get(copied_until..pos).unwrap_or_default());
            copied_until = end;
            pos = end;
        } else {
            pos = run_end;
        }
    }

    finish_rewritten(output, text, copied_until)
}

fn is_pipe_row(line: &str) -> bool {
    let trimmed = line.trim_matches([' ', '\t']);
    trimmed.len() >= 3 && trimmed.starts_with('|') && trimmed.ends_with('|')
}

fn is_pipe_separator(line: &str) -> bool {
    let trimmed = line.trim_matches([' ', '\t']);
    if trimmed.len() < 3 || !trimmed.starts_with('|') || !trimmed.ends_with('|') {
        return false;
    }
    trimmed
        .get(1..trimmed.len() - 1)
        .unwrap_or_default()
        .bytes()
        .all(|byte| matches!(byte, b' ' | b'\t' | b':' | b'|' | b'-'))
}

fn strip_markdown_pipe_tables(text: &str) -> Option<String> {
    let lines = split_lines(text);
    let mut output: Option<String> = None;
    let mut i = 0;

    while let Some(&header) = lines.get(i) {
        let is_table = header.has_newline
            && is_pipe_row(header.content(text))
            && lines
                .get(i + 1)
                .is_some_and(|sep| sep.has_newline && is_pipe_separator(sep.content(text)))
            && lines
                .get(i + 2)
                .is_some_and(|row| is_pipe_row(row.content(text)));

        if is_table {
            output.get_or_insert_with(|| {
                let mut buffer = String::with_capacity(text.len());
                buffer.push_str(text.get(..header.start).unwrap_or_default());
                buffer
            });
            let mut end_idx = i + 3;
            while lines
                .get(end_idx)
                .is_some_and(|row| is_pipe_row(row.content(text)))
            {
                end_idx += 1;
            }
            i = end_idx;
        } else {
            if let Some(out) = output.as_mut() {
                out.push_str(header.with_newline(text));
            }
            i += 1;
        }
    }

    output
}

fn unwrap_markdown_links(text: &str) -> Option<String> {
    let mut output: Option<String> = None;
    let mut copied_until = 0;
    let mut pos = 0;

    while let Some(open_rel) = text.get(pos..).and_then(|tail| tail.find('[')) {
        let open = pos + open_rel;
        let Some(close_rel) = text.get(open + 1..).and_then(|tail| tail.find(']')) else {
            break;
        };
        let close = open + 1 + close_rel;

        if close > open + 1
            && let Some(in_paren) = text
                .get(close + 1..)
                .and_then(|tail| tail.strip_prefix('('))
            && let Some(prefix_len) = link_url_prefix_len(in_paren)
        {
            let url_tail = in_paren.get(prefix_len..).unwrap_or_default();
            let stop = url_tail
                .char_indices()
                .find(|&(_, ch)| ch == ')' || is_python_whitespace(ch));
            if let Some((tail_len, ')')) = stop
                && tail_len > 0
            {
                let match_end = close + 1 + 1 + prefix_len + tail_len + 1;
                let out = output.get_or_insert_with(|| String::with_capacity(text.len()));
                out.push_str(text.get(copied_until..open).unwrap_or_default());
                out.push_str(text.get(open + 1..close).unwrap_or_default());
                copied_until = match_end;
                pos = match_end;
                continue;
            }
        }

        // Any `[` inside `open + 1..close` shares this same first `]` at `close`
        // and therefore sees the same non-matching suffix after `close`.
        pos = close + 1;
    }

    finish_rewritten(output, text, copied_until)
}

fn link_url_prefix_len(text: &str) -> Option<usize> {
    if text.starts_with("https://") {
        Some("https://".len())
    } else if text.starts_with("http://") {
        Some("http://".len())
    } else if text.starts_with('/') {
        Some(1)
    } else {
        None
    }
}

fn strip_bare_urls(text: &str) -> Option<String> {
    let mut output: Option<String> = None;
    let mut copied_until = 0;
    let mut pos = 0;

    while let Some(rel) = text.get(pos..).and_then(|tail| tail.find("http")) {
        let start = pos + rel;
        let tail = text.get(start..).unwrap_or_default();
        let prefix_len = if tail.starts_with("https://") {
            "https://".len()
        } else if tail.starts_with("http://") {
            "http://".len()
        } else {
            pos = start + "http".len();
            continue;
        };

        let url_tail = tail.get(prefix_len..).unwrap_or_default();
        let tail_len = url_tail
            .char_indices()
            .find(|&(_, ch)| is_python_whitespace(ch) || matches!(ch, ')' | '>' | ']' | '"' | '\''))
            .map_or(url_tail.len(), |(index, _)| index);

        if tail_len > 0 {
            let match_end = start + prefix_len + tail_len;
            let out = output.get_or_insert_with(|| String::with_capacity(text.len()));
            out.push_str(text.get(copied_until..start).unwrap_or_default());
            copied_until = match_end;
            pos = match_end;
        } else {
            pos = start + prefix_len;
        }
    }

    finish_rewritten(output, text, copied_until)
}

fn collapse_blank_lines_and_trim(text: &str) -> String {
    let mut collapsed = String::with_capacity(text.len());
    let mut newline_run = 0_usize;
    for ch in text.chars() {
        if ch == '\n' {
            newline_run += 1;
            if newline_run <= 2 {
                collapsed.push('\n');
            }
        } else {
            newline_run = 0;
            collapsed.push(ch);
        }
    }
    collapsed.trim_matches(is_python_whitespace).to_owned()
}

/// The columns of a Search Entity's row that its index text reads.
pub(crate) struct IndexTextSource<'a> {
    pub(crate) kind: EntityKind,
    pub(crate) qualified_name: &'a str,
    pub(crate) title: &'a str,
    pub(crate) description: &'a str,
    /// The Call Root's name, a space and the Provider's display name; empty
    /// for an Authored Tool.
    pub(crate) provider_name: &'a str,
    pub(crate) field_names: &'a str,
}

/// The text of one Search Entity for the manifest's index text, without the
/// document prefix, which the model adds.
///
/// A Provider Tool gives its Provider's display name with the words of its
/// path, its title, its description and its field names, one per line. A
/// Private or Shared Tool has no Provider and no title: the words of its path,
/// its description and its field names.
pub(crate) fn index_text(source: &IndexTextSource<'_>) -> String {
    match MANIFEST.index_text {
        IndexText::PathTitleDescriptionParameterNames
        | IndexText::BoundedProviderPathTitleDescriptionFieldNames => {
            let path = segment_words(source.qualified_name).join(" ");
            match source.kind {
                EntityKind::ProviderTool => {
                    let header = provider_header(source, &path);
                    format!("{header}\n{}\n{}", source.description, source.field_names)
                }
                EntityKind::PrivateTool | EntityKind::SharedTool => {
                    format!("{path}\n{}\n{}", source.description, source.field_names)
                }
            }
        }
    }
}

/// Shapes a Provider Tool's index text when its baseline text exceeds
/// [`MANIFEST`]'s token limit: removes documentation boilerplate from
/// `source.description`, reserves up to [`TAIL_FIELD_TOKEN_RESERVE`] content
/// tokens for `bounded_fields`, and truncates the cleaned description to fit
/// the remaining [`CONTENT_TOKEN_LIMIT`] content tokens
/// (`add_special_tokens = false`).
///
/// # Errors
///
/// Propagates [`EmbedError`] when the model's tokenizer rejects text during
/// token counting or slicing.
pub(crate) fn bounded_provider_index_text(
    source: &IndexTextSource<'_>,
    bounded_fields: &str,
    model: &dyn Embed,
) -> Result<String, EmbedError> {
    let path = segment_words(source.qualified_name).join(" ");
    let header = provider_header(source, &path);
    let remaining = CONTENT_TOKEN_LIMIT.saturating_sub(model.count_tokens(&header, false)?);
    let fields_head = model.slice_content_tokens(bounded_fields, TAIL_FIELD_TOKEN_RESERVE)?;
    let description_budget = remaining.saturating_sub(model.count_tokens(fields_head, false)?);
    let cleaned_description = clean_provider_description(source.description);
    let description_head = model.slice_content_tokens(&cleaned_description, description_budget)?;
    Ok(format!("{header}\n{description_head}\n{fields_head}"))
}

fn provider_header(source: &IndexTextSource<'_>, segmented_path: &str) -> String {
    let (call_root, display_name) = source
        .provider_name
        .split_once(' ')
        .unwrap_or((source.provider_name, ""));
    let display_name = if display_name.is_empty() {
        call_root
    } else {
        display_name
    };
    format!("{display_name} {segmented_path}\n{}", source.title)
}

/// The last segment of `path`, without a trailing `[]`, when `path` is two
/// or more identifiers joined by dots, each after the first optionally
/// followed by `[]`. An identifier starts with an ASCII letter or `_`, and
/// goes on with letters, digits or `_`.
fn identifier_path_leaf(path: &str) -> Option<&str> {
    let mut segments = path.split('.');
    let root = segments.next()?;
    if !is_identifier(root) {
        return None;
    }
    let mut leaf = None;
    for segment in segments {
        let name = segment.strip_suffix("[]").unwrap_or(segment);
        if !is_identifier(name) {
            return None;
        }
        leaf = Some(name);
    }
    leaf
}

fn is_identifier(name: &str) -> bool {
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_alphanumeric() || character == '_')
}

/// The lowercase words of a name: parts split at `_`, then at each change of
/// case, a run of capitals before a capitalized word (`HTTPServer` gives
/// `http server`), and each run of digits. Other characters split words and
/// are dropped.
fn segment_words(name: &str) -> Vec<String> {
    let mut words = Vec::new();
    for part in name.split('_') {
        let characters: Vec<char> = part.chars().collect();
        let mut start = 0;
        while let Some(&first) = characters.get(start) {
            let end = word_end(&characters, start, first);
            if let Some(end) = end {
                words.push(
                    characters
                        .get(start..end)
                        .unwrap_or_default()
                        .iter()
                        .collect::<String>()
                        .to_lowercase(),
                );
                start = end;
            } else {
                start += 1;
            }
        }
    }
    words
}

/// Where the word that starts at `start` ends, or `None` when no word
/// starts there.
fn word_end(characters: &[char], start: usize, first: char) -> Option<usize> {
    let run = |from: usize, test: fn(&char) -> bool| {
        characters
            .get(from..)
            .unwrap_or_default()
            .iter()
            .take_while(|character| test(character))
            .count()
            + from
    };
    if first.is_ascii_uppercase() {
        let capitals = run(start, char::is_ascii_uppercase);
        let next_is_lower = characters
            .get(capitals)
            .is_some_and(char::is_ascii_lowercase);
        // Capitals before a capitalized word: all but the last.
        if capitals - start >= 2 && next_is_lower {
            return Some(capitals - 1);
        }
        // One capital and its lowercase letters.
        if next_is_lower {
            return Some(run(start + 1, char::is_ascii_lowercase));
        }
        return Some(capitals);
    }
    if first.is_ascii_lowercase() {
        return Some(run(start, char::is_ascii_lowercase));
    }
    if first.is_ascii_digit() {
        return Some(run(start, char::is_ascii_digit));
    }
    None
}

#[cfg(test)]
/// Test double delegating to [`Embed`]'s default whitespace-word token
/// counting and slicing.
pub(crate) struct WhitespaceEmbed;

#[cfg(test)]
impl Embed for WhitespaceEmbed {
    fn embed_query(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(vec![0.0; MANIFEST.dimension])
    }

    fn embed_document(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(vec![0.0; MANIFEST.dimension])
    }
}

#[cfg(test)]
mod tests {
    use coral_embed::{Embed, EmbedError, MANIFEST};

    use super::{
        IndexTextSource, WhitespaceEmbed, bounded_field_names_from_paths,
        bounded_provider_index_text, clean_provider_description, field_names, index_text,
        segment_words,
    };
    use crate::types::EntityKind;

    /// Each expected value is the harness's own output for the same input
    /// (`segment_words` and `parameter_names` in `semantic_prototype.py`).
    #[test]
    fn names_split_into_words_as_the_bench_split_them() {
        for (name, words) in [
            ("getForecast", &["get", "forecast"][..]),
            ("HTTPServer_url", &["http", "server", "url"]),
            ("X509CertURL", &["x", "509", "cert", "url"]),
            ("ABc", &["a", "bc"]),
            ("temperatureC", &["temperature", "c"]),
            ("list_users.v2", &["list", "users", "v", "2"]),
            ("odata.nextLink", &["odata", "next", "link"]),
            ("éclair_x", &["clair", "x"]),
            ("a__b", &["a", "b"]),
            ("__", &[]),
            ("9lives", &["9", "lives"]),
        ] {
            assert_eq!(segment_words(name), words, "{name}");
        }
    }

    #[test]
    fn field_names_keep_each_identifier_leaf_once_as_the_bench_did() {
        let paths = [
            "input",
            "input.city",
            "input.body.incident_id",
            "input.items[].userName",
            "result.temperatureC",
            "input.headers[key]",
            "input.0",
            "result.items[].incident_id",
            "input.body.Incident_ID",
            "result.__",
            "input.x-request-id",
            "result",
            "input.ÿcount",
        ];

        assert_eq!(
            field_names(paths),
            "city incident id user name temperature c"
        );
    }

    #[test]
    fn field_names_stop_at_the_cap() {
        let paths = (0..150).map(|field| format!("input.field{field}"));
        let paths = paths.collect::<Vec<_>>();

        let names = field_names(paths.iter().map(String::as_str));

        assert_eq!(
            names.split(' ').filter(|word| *word == "field").count(),
            100
        );
    }

    #[test]
    fn bounded_provider_field_names_excludes_non_success_and_wrapper_roots_and_sorts_shallow_first()
    {
        // Verifies shallow-first 2xx output-field ordering, non-success exclusion,
        // and HTTP `result.data.content` vs MCP `result.data.structuredContent` rules.
        let entries = [
            ("input", false),
            ("input.repoName", false),
            ("result.data", true),
            ("result.data[]", true),
            ("result.data.aDeep", true),
            ("result.data.aDeep.nestedLeaf", true),
            ("result.data.content", true),
            ("result.data.documentationUrl", false),
            ("result.data.errorCode", false),
            ("result.data.structuredContent", true),
            ("result.data.structuredContent[]", true),
            ("result.data.structuredContent.answer", true),
            ("result.data.zShallow", true),
        ];

        assert_eq!(
            bounded_field_names_from_paths(entries),
            "repo name a deep content z shallow nested leaf answer"
        );
    }

    #[test]
    fn bounded_provider_field_names_caps_inputs_at_100_and_new_success_outputs_at_16() {
        // Deduplicating against an input name must not consume one of the 16 output slots.
        let mut entries: Vec<(String, bool)> = vec![("input.sharedId".to_owned(), false)];
        entries.push(("result.data.sharedId".to_owned(), true));
        for index in 0..20 {
            entries.push((format!("result.data.out{index:02}"), true));
        }
        let bounded = bounded_field_names_from_paths(
            entries
                .iter()
                .map(|(path, success)| (path.as_str(), *success)),
        );
        let expected_outputs = (0..16)
            .map(|index| format!("out {index:02}"))
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(bounded, format!("shared id {expected_outputs}"));

        // 90 inputs leave only 10 slots within the 100-name total cap.
        let mut near_cap: Vec<(String, bool)> = (0..90)
            .map(|index| (format!("input.in{index:03}"), false))
            .collect();
        for index in 0..20 {
            near_cap.push((format!("result.data.out{index:02}"), true));
        }
        let near_cap_fields = bounded_field_names_from_paths(
            near_cap
                .iter()
                .map(|(path, success)| (path.as_str(), *success)),
        );
        assert_eq!(
            near_cap_fields.split(' ').filter(|w| *w == "in").count(),
            90
        );
        assert_eq!(
            near_cap_fields.split(' ').filter(|w| *w == "out").count(),
            10
        );

        // 105 inputs hit the 100-name cap and emit zero output names.
        let mut over_cap: Vec<(String, bool)> = (0..105)
            .map(|index| (format!("input.in{index:03}"), false))
            .collect();
        over_cap.push(("result.data.out00".to_owned(), true));
        let over_cap_fields = bounded_field_names_from_paths(
            over_cap
                .iter()
                .map(|(path, success)| (path.as_str(), *success)),
        );
        assert_eq!(
            over_cap_fields.split(' ').filter(|w| *w == "in").count(),
            100
        );
        assert_eq!(
            over_cap_fields.split(' ').filter(|w| *w == "out").count(),
            0
        );
    }

    const LIST_COMMITS_DESC_SHORT: &str = concat!(
        "**Signature verification object**\n\n",
        "The response will include a `verification` object that describes the result of ",
        "verifying the commit's signature. The following fields are included in the ",
        "`verification` object:\n\n",
        "| Name | Type | Description |\n",
        "| ---- | ---- | ----------- |\n",
        "| `verified` | `boolean` | Indicates whether GitHub considers the signature in this commit to be verified. |\n",
        "| `reason` | `string` | The reason for verified value. |\n\n",
        "These are the possible values for `reason` in the `verification` object:\n\n",
        "| Value | Description |\n",
        "| ----- | ----------- |\n",
        "| `expired_key` | The key that made the signature is expired. |\n",
        "| `valid` | None of the above errors applied, so the signature is considered to be verified. |\n",
        "API method documentation",
    );

    const MIXED_CLEAN_FIXTURE: &str = concat!(
        "List commits on a repository. Read the [commit guide](https://docs.example.com/commits) ",
        "or https://api.example.com/v1/status.\n\n",
        "```bash\ncurl -s https://api.example.com/repos/o/r/commits\n```\n\n",
        "| Code | Reason |\n| --- | --- |\n| 200 | OK |\n\n",
        "**Signature verification object**\n",
        "The response includes PGP key verification fields.\n\n",
        "#### Monitor Types\n",
        "Supports metric, composite, and SLO alerts.\n",
        "API method documentation",
    );

    const ALL_APPENDICES_FIXTURE: &str = concat!(
        "Intro\n",
        "**Fine-grained access tokens for \"List\"**\nTok body\n",
        "**Sample response**\nResp 1\n",
        "**Sample Responses**\nResp 2\n",
        "**Rate limits**\n100/m\n",
        "**Scopes:**\nread:all\n",
        "**[Permissions](#permissions) required:**\nadmin\n",
        "## Kept Heading\n",
        "<note>Kept XML</note>\n",
        "**Other Bold Heading**\nKept bold body\n",
        "**Scopes**\nTrailing scope\n",
        "API method documentation",
    );

    #[test]
    fn clean_provider_description_matches_reference_fixtures() {
        // Expected outputs for each boilerplate-cleaning rule.
        let cases = [
            (
                "github.repos.listCommits",
                LIST_COMMITS_DESC_SHORT,
                "API method documentation",
            ),
            (
                "mixed prose, fence, table, appendix, heading",
                MIXED_CLEAN_FIXTURE,
                "List commits on a repository. Read the commit guide or \n\n#### Monitor Types\nSupports metric, composite, and SLO alerts.\nAPI method documentation",
            ),
            (
                "unchanged preserves extra newlines and outer spaces",
                "  Keep\n\n\nspaces  ",
                "  Keep\n\n\nspaces  ",
            ),
            (
                "inline triple backticks",
                "Use ```foo bar``` now.",
                "Use now.",
            ),
            (
                "six consecutive backticks",
                "Before `````` after",
                "Before after",
            ),
            ("empty backtick fence", "A\n```\n```\nB", "A\n\nB"),
            (
                "empty tilde fence unchanged",
                "A\n~~~\n~~~\nB",
                "A\n~~~\n~~~\nB",
            ),
            (
                "multiline tilde fence",
                "A\n~~~json\n{\"a\": 1}\n~~~\nB",
                "A\n\nB",
            ),
            (
                "four backtick opening backtracks to three",
                "A\n````json\ncode\n```\nB",
                "A\n\nB",
            ),
            (
                "pipe table without rows unchanged",
                "| A | B |\n| - | - |\nAfter",
                "| A | B |\n| - | - |\nAfter",
            ),
            (
                "pipe table at EOF without trailing newline",
                "Intro\n| A | B |\n| - | - |\n| 1 | 2 |",
                "Intro",
            ),
            (
                "nested opening bracket in link",
                "[outer [inner](https://x.com/a)",
                "outer [inner",
            ),
            (
                "empty root link and bare scheme link preserved",
                "[x](/) and [y](https://) and [z](/docs)",
                "[x](/) and [y](https://) and z",
            ),
            (
                "bare URL stops at delimiters",
                "See (https://a.test/x), <http://b.test/y>, \"https://c.test/z\", https:// end",
                "See (), <>, \"\", https:// end",
            ),
            (
                "all closed-list appendices with preserved headings and XML",
                ALL_APPENDICES_FIXTURE,
                "Intro\n## Kept Heading\n<note>Kept XML</note>\n**Other Bold Heading**\nKept bold body\n\nAPI method documentation",
            ),
        ];

        for (case, raw, expected) in cases {
            assert_eq!(clean_provider_description(raw), expected, "{case}");
        }
    }

    #[test]
    fn bounded_provider_index_text_bounds_long_provider_tool_and_preserves_field_tail() {
        let model = WhitespaceEmbed;

        // 600-word description + 4-word bounded field list.
        let long_words = (0..600)
            .map(|i| format!("w{i:03}"))
            .collect::<Vec<_>>()
            .join(" ");
        let source = IndexTextSource {
            kind: EntityKind::ProviderTool,
            qualified_name: "longOp",
            title: "Long op",
            description: &long_words,
            provider_name: "coral.providers.svc Svc",
            field_names: "alpha beta data out1 out2",
        };
        let baseline = index_text(&source);
        assert!(model.count_tokens(&baseline, true).unwrap() > MANIFEST.max_tokens);

        let shaped = bounded_provider_index_text(&source, "alpha beta out1 out2", &model).unwrap();
        assert_eq!(model.count_tokens(&shaped, true).unwrap(), 512);
        let lines = shaped.lines().collect::<Vec<_>>();
        assert_eq!(lines.first().copied(), Some("Svc long op"));
        assert_eq!(lines.get(1).copied(), Some("Long op"));
        assert_eq!(lines.get(3).copied(), Some("alpha beta out1 out2"));
        // Header is 5 words ("Svc", "long", "op", "Long", "op"), fields are 4 words -> 501 desc words (w000..=w500).
        let desc_line = lines.get(2).copied().unwrap();
        assert!(desc_line.starts_with("w000 "));
        assert!(desc_line.ends_with(" w500"));

        // Bounded fields longer than the 96-token tail reserve slice to 96 tokens, leaving 510 - 5 - 96 = 409 desc tokens.
        let many_fields = (0..120)
            .map(|i| format!("f{i:03}"))
            .collect::<Vec<_>>()
            .join(" ");
        let capped = bounded_provider_index_text(&source, &many_fields, &model).unwrap();
        assert_eq!(model.count_tokens(&capped, true).unwrap(), 512);
        let capped_lines = capped.lines().collect::<Vec<_>>();
        let f_line = capped_lines.get(3).copied().unwrap();
        assert_eq!(model.count_tokens(f_line, false).unwrap(), 96);
        assert!(f_line.starts_with("f000 ") && f_line.ends_with(" f095"));
        let d_line = capped_lines.get(2).copied().unwrap();
        assert_eq!(model.count_tokens(d_line, false).unwrap(), 409);
        assert!(d_line.starts_with("w000 ") && d_line.ends_with(" w408"));

        // `github.repos.listCommits`: appendix collapses to "API method documentation" and keeps bounded fields.
        let list_commits = IndexTextSource {
            kind: EntityKind::ProviderTool,
            qualified_name: "repos.listCommits",
            title: "List commits",
            description: "**Signature verification object**\n\n| Name | Type |\n| --- | --- |\n| `verified` | `boolean` |\nAPI method documentation",
            provider_name: "github GitHub",
            field_names: "author committer data status",
        };
        let shaped_commits = bounded_provider_index_text(
            &list_commits,
            "author committer owner page path per page repo sha since until",
            &model,
        )
        .unwrap();
        assert_eq!(
            shaped_commits,
            "GitHub repos list commits\nList commits\nAPI method documentation\nauthor committer owner page path per page repo sha since until"
        );
    }

    #[test]
    fn bounded_provider_index_text_propagates_tokenizer_errors() {
        struct FailingTokenizer;

        impl Embed for FailingTokenizer {
            fn embed_query(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
                Ok(vec![0.0; MANIFEST.dimension])
            }

            fn embed_document(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
                Ok(vec![0.0; MANIFEST.dimension])
            }

            fn count_tokens(
                &self,
                _text: &str,
                _add_special_tokens: bool,
            ) -> Result<usize, EmbedError> {
                Err(EmbedError::Output("injected tokenizer failure".to_owned()))
            }
        }

        let source = IndexTextSource {
            kind: EntityKind::ProviderTool,
            qualified_name: "op",
            title: "Op",
            description: "Desc",
            provider_name: "svc Svc",
            field_names: "id",
        };
        let err = bounded_provider_index_text(&source, "id", &FailingTokenizer)
            .expect_err("tokenizer error must propagate");
        assert!(matches!(err, EmbedError::Output(_)));
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the test reads where the developer put the model's files"
    )]
    #[test]
    #[ignore = "loads the model; set CORAL_EMBED_MODEL_DIR"]
    fn real_bge_tokenizer_matches_reference_on_list_commits_and_long_descriptions() {
        use sha2::{Digest as _, Sha256};
        use std::num::NonZeroUsize;
        use std::path::PathBuf;

        let dir = std::env::var_os("CORAL_EMBED_MODEL_DIR")
            .map(PathBuf::from)
            .expect("set CORAL_EMBED_MODEL_DIR to a folder with model.onnx and tokenizer.json");
        let model = coral_embed::Model::load(&dir, NonZeroUsize::new(1).unwrap()).unwrap();

        let list_commits_desc = concat!(
            "**Signature verification object**\n\n",
            "The response will include a `verification` object that describes the result of ",
            "verifying the commit's signature. The following fields are included in the ",
            "`verification` object:\n\n",
            "| Name | Type | Description |\n",
            "| ---- | ---- | ----------- |\n",
            "| `verified` | `boolean` | Indicates whether GitHub considers the signature in this commit to be verified. |\n",
            "| `reason` | `string` | The reason for verified value. Possible values and their meanings are enumerated in table below. |\n",
            "| `signature` | `string` | The signature that was extracted from the commit. |\n",
            "| `payload` | `string` | The value that was signed. |\n",
            "| `verified_at` | `string` | The date the signature was verified by GitHub. |\n\n",
            "These are the possible values for `reason` in the `verification` object:\n\n",
            "| Value | Description |\n",
            "| ----- | ----------- |\n",
            "| `expired_key` | The key that made the signature is expired. |\n",
            "| `not_signing_key` | The \"signing\" flag is not among the usage flags in the GPG key that made the signature. |\n",
            "| `gpgverify_error` | There was an error communicating with the signature verification service. |\n",
            "| `gpgverify_unavailable` | The signature verification service is currently unavailable. |\n",
            "| `unsigned` | The object does not include a signature. |\n",
            "| `unknown_signature_type` | A non-PGP signature was found in the commit. |\n",
            "| `no_user` | No user was associated with the `committer` email address in the commit. |\n",
            "| `unverified_email` | The `committer` email address in the commit was associated with a user, but the email address is not verified on their account. |\n",
            "| `bad_email` | The `committer` email address in the commit is not included in the identities of the PGP key that made the signature. |\n",
            "| `unknown_key` | The key that made the signature has not been registered with any user's account. |\n",
            "| `malformed_signature` | There was an error parsing the signature. |\n",
            "| `invalid` | The signature could not be cryptographically verified using the key whose key-id was found in the signature. |\n",
            "| `valid` | None of the above errors applied, so the signature is considered to be verified. |\n",
            "API method documentation",
        );
        let list_commits_baseline_fields = "author committer owner page path per page repo sha since until data detail documentation url errors code field index message resource value schemas scim type status url avatar url email events url followers url following url gists url gravatar id html url id login name node id organizations url received events url repos url site admin starred at starred url subscriptions url type user view type comments url commit date comment count tree verification payload reason signature verified verified at files additions blob url changes contents url deletions filename patch previous filename raw url status parents stats total";
        let list_commits_bounded_fields = "author committer owner page path per page repo sha since until comments url commit files html url node id parents stats url avatar url email events url followers url following url gists url gravatar id id";
        let source = IndexTextSource {
            kind: EntityKind::ProviderTool,
            qualified_name: "repos.listCommits",
            title: "List commits",
            description: list_commits_desc,
            provider_name: "github GitHub",
            field_names: list_commits_baseline_fields,
        };
        let baseline = index_text(&source);
        assert!(model.count_tokens(&baseline, true).unwrap() > MANIFEST.max_tokens);

        let shaped =
            bounded_provider_index_text(&source, list_commits_bounded_fields, &model).unwrap();
        assert!(model.count_tokens(&shaped, true).unwrap() <= MANIFEST.max_tokens);
        let sha = Sha256::digest(shaped.as_bytes()).iter().fold(
            String::with_capacity(64),
            |mut hex, byte| {
                use std::fmt::Write as _;
                write!(hex, "{byte:02x}").expect("writing to a String does not fail");
                hex
            },
        );
        // Pinned SHA-256 of the shaped index text for `github.repos.listCommits` under BAAI/bge-small-en-v1.5.
        assert_eq!(
            sha,
            "414c454e213c492293a64de325d91e86cdaabce3f4142caf9d8b342532b84150"
        );

        // Multi-paragraph prose exceeding `MANIFEST.max_tokens` truncates within budget while keeping bounded fields.
        let long_prose = "Retrieve commit metadata for a repository branch. ".repeat(120);
        let long_source = IndexTextSource {
            kind: EntityKind::ProviderTool,
            qualified_name: "repos.listCommits",
            title: "List commits",
            description: &long_prose,
            provider_name: "github GitHub",
            field_names: list_commits_baseline_fields,
        };
        assert!(model.count_tokens(&index_text(&long_source), true).unwrap() > MANIFEST.max_tokens);
        let shaped_long =
            bounded_provider_index_text(&long_source, list_commits_bounded_fields, &model).unwrap();
        assert!(model.count_tokens(&shaped_long, true).unwrap() <= MANIFEST.max_tokens);
        assert!(shaped_long.ends_with(&format!("\n{list_commits_bounded_fields}")));
    }
}
