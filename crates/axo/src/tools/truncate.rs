//! Output truncation shared by the tools (pi `core/tools/truncate.ts`).
//!
//! Two independent limits, whichever is hit first wins: lines (default 2000) and bytes
//! (default 50 KB). Head truncation never returns partial lines.

use std::borrow::Cow;

use serde_json::{Value, json};

pub const DEFAULT_MAX_LINES: usize = 2000;
pub const DEFAULT_MAX_BYTES: usize = 50 * 1024;

/// Inline head+tail budgets (2/5 head + 3/5 tail), totaling `DEFAULT_MAX_LINES` / `DEFAULT_MAX_BYTES`.
pub(crate) const HEAD_BYTES: usize = 20 * 1024;
pub(crate) const TAIL_BYTES: usize = DEFAULT_MAX_BYTES - HEAD_BYTES;
pub(crate) const HEAD_LINES: usize = DEFAULT_MAX_LINES * 2 / 5;
pub(crate) const TAIL_LINES: usize = DEFAULT_MAX_LINES - HEAD_LINES;

pub(crate) const PROGRAM_MAX_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const PROGRAM_COMMAND_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_lines: usize,
    pub max_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_lines: DEFAULT_MAX_LINES,
            max_bytes: DEFAULT_MAX_BYTES,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruncatedBy {
    Lines,
    Bytes,
}

/// A cut of `content`; the kept text is always a contiguous slice of the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Truncation<'a> {
    pub content: &'a str,
    /// Which limit was hit; `None` when nothing was cut.
    pub truncated_by: Option<TruncatedBy>,
    pub total_lines: usize,
    pub total_bytes: usize,
    /// Complete lines kept.
    pub output_lines: usize,
    pub output_bytes: usize,
    /// The first line alone exceeds the byte limit (head cut; `content` is empty).
    pub first_line_exceeds_limit: bool,
    pub max_lines: usize,
    pub max_bytes: usize,
}

impl Truncation<'_> {
    pub(crate) fn truncated(&self) -> bool {
        self.truncated_by.is_some()
    }
}

/// pi's `TruncationResult` without its `content`, for tool details.
pub(crate) fn truncation_details(truncation: &Truncation<'_>) -> Value {
    json!({
        "truncated": truncation.truncated(),
        "truncatedBy": truncation.truncated_by.map(|by| match by {
            TruncatedBy::Lines => "lines",
            TruncatedBy::Bytes => "bytes",
        }),
        "totalLines": truncation.total_lines,
        "totalBytes": truncation.total_bytes,
        "outputLines": truncation.output_lines,
        "outputBytes": truncation.output_bytes,
        "firstLineExceedsLimit": truncation.first_line_exceeds_limit,
        "maxLines": truncation.max_lines,
        "maxBytes": truncation.max_bytes,
    })
}

/// `content` without a trailing newline and its line count (pi `splitLinesForCounting`).
fn split_for_counting(content: &str) -> (&str, usize) {
    if content.is_empty() {
        return (content, 0);
    }
    let body = content.strip_suffix('\n').unwrap_or(content);
    (body, body.split('\n').count())
}

/// `1023B`, `1.5KB`, `2.0MB`.
pub fn format_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1}KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1}MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

/// Keeps the first lines/bytes (file reads). Never returns a partial line: when the
/// first line alone exceeds the byte limit, `content` is empty and
/// `first_line_exceeds_limit` is set.
pub fn truncate_head(content: &str, limits: Limits) -> Truncation<'_> {
    let Limits {
        max_lines,
        max_bytes,
    } = limits;
    let total_bytes = content.len();
    let (body, total_lines) = split_for_counting(content);
    let mut result = Truncation {
        content,
        truncated_by: None,
        total_lines,
        total_bytes,
        output_lines: total_lines,
        output_bytes: total_bytes,
        first_line_exceeds_limit: false,
        max_lines,
        max_bytes,
    };
    if total_lines <= max_lines && total_bytes <= max_bytes {
        return result;
    }

    if body.split('\n').next().map_or(0, str::len) > max_bytes {
        result.content = "";
        result.truncated_by = Some(TruncatedBy::Bytes);
        result.output_lines = 0;
        result.output_bytes = 0;
        result.first_line_exceeds_limit = true;
        return result;
    }

    let mut lines = 0;
    let mut bytes = 0;
    let mut by = TruncatedBy::Lines;
    for (i, line) in body.split('\n').take(max_lines).enumerate() {
        let line_bytes = line.len() + usize::from(i > 0);
        if bytes + line_bytes > max_bytes {
            by = TruncatedBy::Bytes;
            break;
        }
        lines += 1;
        bytes += line_bytes;
    }
    if lines >= max_lines && bytes <= max_bytes {
        by = TruncatedBy::Lines;
    }

    result.content = &body[..bytes];
    result.truncated_by = Some(by);
    result.output_lines = lines;
    result.output_bytes = bytes;
    result
}

/// Cuts a line to `max_chars` chars plus `... [truncated]` (grep match lines). Returns the
/// text and whether it was cut.
pub fn truncate_line(line: &str, max_chars: usize) -> (Cow<'_, str>, bool) {
    match line.char_indices().nth(max_chars) {
        Some((end, _)) => (Cow::Owned(format!("{}... [truncated]", &line[..end])), true),
        None => (Cow::Borrowed(line), false),
    }
}

/// A head+tail cut of oversized text. `head` and `tail` are disjoint UTF-8 slices of the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeadTail<'a> {
    pub head: &'a str,
    pub tail: &'a str,
    pub omitted_lines: usize,
    pub omitted_bytes: usize,
    pub total_lines: usize,
    pub total_bytes: usize,
    pub head_lines: usize,
    pub tail_lines: usize,
}

/// Splits oversized `text` into 2/5 head and 3/5 tail within `limits`, returning `None` when it
/// fits. Falls back to UTF-8 char boundaries when a single line exceeds the head or tail byte
/// budget.
pub(crate) fn truncate_head_tail(text: &str, limits: Limits) -> Option<HeadTail<'_>> {
    let total_bytes = text.len();
    let (body, total_lines) = split_for_counting(text);
    if total_lines <= limits.max_lines && total_bytes <= limits.max_bytes {
        return None;
    }

    let head_byte_budget = two_fifths(limits.max_bytes);
    let tail_byte_budget = limits.max_bytes - head_byte_budget;
    let head_line_budget = two_fifths(limits.max_lines);
    let tail_line_budget = limits.max_lines - head_line_budget;

    let head_trunc = truncate_head(
        body,
        Limits {
            max_lines: head_line_budget,
            max_bytes: head_byte_budget,
        },
    );
    let (head, head_lines, head_partial) = if head_trunc.first_line_exceeds_limit {
        let end = floor_char_boundary(body, head_byte_budget);
        let slice = &body[..end];
        (slice, usize::from(!slice.is_empty()), true)
    } else {
        (head_trunc.content, head_trunc.output_lines, false)
    };

    let remainder = if head_partial || head_lines == 0 {
        &body[head.len()..]
    } else {
        let rest = &body[head.len()..];
        rest.strip_prefix('\n').unwrap_or(rest)
    };

    let mut tail_lines = 0;
    let mut tail_bytes = 0;
    if tail_line_budget > 0 && tail_byte_budget > 0 && !remainder.is_empty() {
        let mut lines_iter = remainder.rsplit('\n');
        if let Some(last_line) = lines_iter.next() {
            if last_line.len() > tail_byte_budget {
                let start =
                    ceil_char_boundary(remainder, remainder.len().saturating_sub(tail_byte_budget));
                tail_bytes = remainder.len() - start;
                tail_lines = usize::from(tail_bytes > 0);
            } else {
                tail_bytes = last_line.len();
                tail_lines = 1;
                for line in lines_iter {
                    if tail_lines >= tail_line_budget {
                        break;
                    }
                    let added = line.len() + 1;
                    if tail_bytes + added > tail_byte_budget {
                        break;
                    }
                    tail_bytes += added;
                    tail_lines += 1;
                }
            }
        }
    }
    let tail = &remainder[remainder.len() - tail_bytes..];

    Some(HeadTail {
        head,
        tail,
        omitted_lines: total_lines.saturating_sub(head_lines + tail_lines),
        omitted_bytes: total_bytes.saturating_sub(head.len() + tail.len()),
        total_lines,
        total_bytes,
        head_lines,
        tail_lines,
    })
}

/// `n * 2 / 5` without overflowing for large `n` (such as `usize::MAX`).
fn two_fifths(n: usize) -> usize {
    (n / 5) * 2 + (n % 5) * 2 / 5
}

/// The largest char boundary of `text` at or below `index` (`str::floor_char_boundary`
/// is above the MSRV).
pub(crate) fn floor_char_boundary(text: &str, index: usize) -> usize {
    let mut end = index.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// The smallest char boundary of `text` at or above `index` (`str::ceil_char_boundary`
/// is above the MSRV).
fn ceil_char_boundary(text: &str, index: usize) -> usize {
    let mut start = index.min(text.len());
    while !text.is_char_boundary(start) {
        start += 1;
    }
    start
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_tail_cuts_short_lines_by_line_budget_with_trailing_newline() {
        let mut text = String::new();
        for n in 1..=2500 {
            text.push_str(&format!("l{n}\n"));
        }
        assert!(text.len() < HEAD_BYTES);
        let cut = truncate_head_tail(&text, Limits::default()).expect("line budget hit");
        assert_eq!(cut.total_lines, 2500);
        assert_eq!(cut.head_lines, HEAD_LINES);
        assert_eq!(cut.tail_lines, TAIL_LINES);
        assert_eq!(cut.omitted_lines, 500);
        assert_eq!(cut.head.lines().next(), Some("l1"));
        assert_eq!(cut.head.lines().last(), Some("l800"));
        assert_eq!(cut.tail.lines().next(), Some("l1301"));
        assert_eq!(cut.tail.lines().last(), Some("l2500"));
        assert_eq!(
            cut.head.len() + cut.tail.len() + cut.omitted_bytes,
            text.len()
        );
    }

    #[test]
    fn head_tail_falls_back_to_char_boundaries_on_single_line_json() {
        let payload = format!("{{\"data\":\"{}\"}}", "x".repeat(60 * 1024));
        let cut = truncate_head_tail(&payload, Limits::default()).expect("byte budget hit");
        assert_eq!(cut.total_lines, 1);
        assert_eq!(cut.head.len(), HEAD_BYTES);
        assert_eq!(cut.tail.len(), TAIL_BYTES);
        assert_eq!(cut.omitted_lines, 0);
        assert_eq!(cut.omitted_bytes, payload.len() - HEAD_BYTES - TAIL_BYTES);
        assert!(cut.head.starts_with("{\"data\":\""));
        assert!(cut.tail.ends_with("\"}"));

        // Fitting input returns None.
        assert_eq!(truncate_head_tail("short\n", Limits::default()), None);
    }

    #[test]
    fn head_tail_respects_multibyte_utf8_boundaries() {
        let text = "€".repeat(20_000); // 60,000 bytes, 3 bytes per char
        let limits = Limits {
            max_lines: usize::MAX,
            max_bytes: 50_000, // head=20_000 (not % 3), tail=30_000
        };
        let cut = truncate_head_tail(&text, limits).expect("byte budget hit");
        assert!(cut.head.len() <= 20_000);
        assert!(cut.tail.len() <= 30_000);
        assert_eq!(cut.head.len() % 3, 0);
        assert_eq!(cut.tail.len() % 3, 0);
        assert_eq!(
            cut.omitted_bytes,
            text.len() - cut.head.len() - cut.tail.len()
        );
    }

    #[test]
    fn head_tail_handles_empty_first_line_and_trailing_newline_exactness() {
        let text = "\nsecond\nthird\nfourth\nfifth\n";
        let cut = truncate_head_tail(
            text,
            Limits {
                max_lines: 3,
                max_bytes: 1024,
            },
        )
        .expect("line limit hit");
        // head_line_budget = 1 ("", empty first line), tail_line_budget = 2 ("fourth\nfifth")
        assert_eq!(cut.total_lines, 5);
        assert_eq!(cut.head_lines, 1);
        assert_eq!(cut.head, "");
        assert_eq!(cut.tail_lines, 2);
        assert_eq!(cut.tail, "fourth\nfifth");
        assert_eq!(cut.omitted_lines, 2);
    }

    #[test]
    fn head_tail_accepts_usize_max_line_limit() {
        let text = "a".repeat(200);
        let cut = truncate_head_tail(
            &text,
            Limits {
                max_lines: usize::MAX,
                max_bytes: 100,
            },
        )
        .expect("byte limit hit");
        assert_eq!(cut.head.len(), 40);
        assert_eq!(cut.tail.len(), 60);
        assert_eq!(cut.omitted_bytes, 100);
    }
}
