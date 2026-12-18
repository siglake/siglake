//! An answer as a table for a person: columns in line, or a line for each
//! column of each row where a table would be wider than the terminal.

use serde_json::value::RawValue;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// One value as a table shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cell {
    pub text: String,
    /// Numbers stand to the right.
    pub right: bool,
}

/// A value of a row read as JSON, as text: a string without its quotes, a
/// number digit for digit as the reader wrote it, a map or a list as its
/// JSON, and nothing for no value.
pub fn cell_of(value: Option<&RawValue>) -> Cell {
    let Some(raw) = value.map(RawValue::get) else { return Cell { text: String::new(), right: false } };
    match raw.as_bytes().first() {
        Some(b'"') => Cell { text: plain(&serde_json::from_str::<String>(raw).unwrap_or_else(|_| raw.to_string())), right: false },
        Some(b'{') | Some(b'[') => Cell { text: plain(raw), right: false },
        Some(b'n') if raw == "null" => Cell { text: String::new(), right: false },
        Some(b't') | Some(b'f') => Cell { text: raw.to_string(), right: false },
        _ => Cell { text: raw.to_string(), right: true },
    }
}

/// A character that a terminal acts on or hides in place of showing it: the
/// control characters (the escape that begins a terminal's own commands and
/// the 8-bit ones among them), those that turn the direction of the text
/// around them, and those that take no room at all. Text that came from a
/// reader or from what a table holds is not shown to a person with any of
/// them in it.
pub fn hidden(c: char) -> bool {
    c.is_control() || matches!(c, '\u{ad}' | '\u{61c}' | '\u{180e}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}' | '\u{fff9}'..='\u{fffb}' | '\u{e0000}'..='\u{e007f}')
}

fn escape(c: char, out: &mut String) {
    match c {
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        c => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
    }
}

/// Text on one line: a line end, a tab and every other character a
/// terminal acts on or hides written as its escape, so that a row stays a
/// row and a terminal is sent nothing that moves its cursor, changes its
/// colours, or shows text in another order than it stands in.
pub fn plain(text: &str) -> String {
    if !text.chars().any(hidden) {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        if hidden(c) {
            escape(c, &mut out);
        } else {
            out.push(c);
        }
    }
    out
}

/// A line of JSON with every such character written as JSON's own escape.
/// JSON has them only inside its texts, so the line says what it said.
pub fn json_plain(line: &str) -> String {
    if !line.chars().any(hidden) {
        return line.to_string();
    }
    let mut out = String::with_capacity(line.len() + 16);
    let mut units = [0u16; 2];
    for c in line.chars() {
        if hidden(c) {
            for unit in c.encode_utf16(&mut units) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Text on its way to a terminal as it arrives, some bytes at a time: its
/// lines stay lines and its tabs tabs, and every other character a terminal
/// acts on or hides is written as its escape.
#[derive(Default)]
pub struct ForTerminal {
    /// The bytes of a character whose last byte has not arrived, or the
    /// first half of a line end.
    held: Vec<u8>,
}

impl ForTerminal {
    pub fn feed(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        if self.held.is_empty() && bytes.iter().all(|byte| matches!(byte, b'\n' | b'\t' | 0x20..=0x7e)) {
            out.extend_from_slice(bytes);
            return;
        }
        self.held.extend_from_slice(bytes);
        let mut whole = match std::str::from_utf8(&self.held) {
            Err(broken) if broken.error_len().is_none() => broken.valid_up_to(),
            _ => self.held.len(),
        };
        if whole > 0 && self.held[whole - 1] == b'\r' {
            whole -= 1;
        }
        let text = String::from_utf8_lossy(&self.held[..whole]).into_owned();
        self.held.drain(..whole);
        Self::shown(&text, out);
    }

    /// The text has ended: what was held of it is shown.
    pub fn finish(&mut self, out: &mut Vec<u8>) {
        let text = String::from_utf8_lossy(&std::mem::take(&mut self.held)).into_owned();
        Self::shown(&text, out);
    }

    fn shown(text: &str, out: &mut Vec<u8>) {
        let mut shown = String::with_capacity(text.len() + 8);
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\n' | '\t' => shown.push(c),
                '\r' if chars.peek() == Some(&'\n') => shown.push(c),
                c if hidden(c) => escape(c, &mut shown),
                c => shown.push(c),
            }
        }
        out.extend_from_slice(shown.as_bytes());
    }
}

/// `text` cut to `most` columns of a terminal, its last an ellipsis.
fn cut(text: &str, most: usize) -> String {
    if most == 0 || text.width() <= most {
        return text.to_string();
    }
    let mut out = String::new();
    let mut width = 0;
    for c in text.chars() {
        let w = c.width().unwrap_or(0);
        if width + w > most.saturating_sub(1) {
            break;
        }
        width += w;
        out.push(c);
    }
    out.push('…');
    out
}

fn pad(out: &mut String, text: &str, width: usize, right: bool, last: bool) {
    let space = width.saturating_sub(text.width());
    if right {
        out.extend(std::iter::repeat(' ').take(space));
        out.push_str(text);
    } else {
        out.push_str(text);
        if !last {
            out.extend(std::iter::repeat(' ').take(space));
        }
    }
}

/// Whether rows are shown a line for each column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expanded {
    /// When the table would be wider than the terminal.
    Auto,
    Always,
    Never,
}

enum Layout {
    Aligned(Vec<usize>),
    Expanded(usize),
}

/// A table written as its rows arrive. The first rows are held until the
/// layout can be chosen from them: `HELD` rows, or all of a shorter answer.
pub struct Table {
    columns: Vec<String>,
    /// The widest a cell is shown in a table of columns; 0 for no most.
    most_aligned: usize,
    /// The same where each column has its own line.
    most_expanded: usize,
    expanded: Expanded,
    /// The terminal's columns, when standard output is one.
    width: Option<usize>,
    held: Vec<Vec<Cell>>,
    layout: Option<Layout>,
    rows: u64,
}

impl Table {
    pub const HELD: usize = 1000;

    pub fn new(columns: Vec<String>, most_aligned: usize, most_expanded: usize, expanded: Expanded, width: Option<usize>) -> Table {
        Table { columns: columns.iter().map(|name| plain(name)).collect(), most_aligned, most_expanded, expanded, width, held: Vec::new(), layout: None, rows: 0 }
    }

    /// Add a row; what can be written by now is added to `out`.
    pub fn push(&mut self, row: Vec<Cell>, out: &mut String) {
        if self.layout.is_none() {
            self.held.push(row);
            if self.held.len() >= Self::HELD {
                self.decide(out);
            }
        } else {
            self.row(&row, out);
        }
    }

    /// The answer has ended: write what is held, and the head of a table with no rows.
    pub fn finish(&mut self, out: &mut String) {
        if self.layout.is_none() {
            self.decide(out);
        }
    }

    fn decide(&mut self, out: &mut String) {
        let most = self.most_aligned;
        let mut widths: Vec<usize> = self.columns.iter().map(|name| name.width()).collect();
        for row in &self.held {
            for (width, cell) in widths.iter_mut().zip(row) {
                let shown = if most == 0 { cell.text.width() } else { cell.text.width().min(most) };
                *width = (*width).max(shown);
            }
        }
        let total: usize = widths.iter().map(|width| width + 2).sum::<usize>() + widths.len().saturating_sub(1);
        let expanded = match self.expanded {
            Expanded::Always => true,
            Expanded::Never => false,
            Expanded::Auto => self.width.is_some_and(|terminal| total > terminal) && self.columns.len() > 1,
        };
        if expanded {
            self.layout = Some(Layout::Expanded(self.columns.iter().map(|name| name.width()).max().unwrap_or(0)));
        } else {
            out.push(' ');
            for (at, (name, width)) in self.columns.iter().zip(&widths).enumerate() {
                if at > 0 {
                    out.push_str(" | ");
                }
                // A column of numbers has its name over their last digits.
                let mut cells = self.held.iter().filter_map(|row| row.get(at)).filter(|cell| !cell.text.is_empty()).peekable();
                let numbers = cells.peek().is_some() && cells.all(|cell| cell.right);
                pad(out, name, *width, numbers, at + 1 == widths.len());
            }
            out.push('\n');
            for (at, width) in widths.iter().enumerate() {
                if at > 0 {
                    out.push('+');
                }
                out.extend(std::iter::repeat('-').take(width + 2));
            }
            out.push('\n');
            self.layout = Some(Layout::Aligned(widths));
        }
        for row in std::mem::take(&mut self.held) {
            self.row(&row, out);
        }
    }

    fn row(&mut self, row: &[Cell], out: &mut String) {
        self.rows += 1;
        match self.layout.as_ref().expect("a layout, once rows are written") {
            Layout::Aligned(widths) => {
                out.push(' ');
                for (at, (cell, width)) in row.iter().zip(widths).enumerate() {
                    if at > 0 {
                        out.push_str(" | ");
                    }
                    pad(out, &cut(&cell.text, self.most_aligned), *width, cell.right, at + 1 == widths.len());
                }
                out.push('\n');
            }
            Layout::Expanded(names) => {
                let head = format!("-[ row {} ]", self.rows);
                out.push_str(&head);
                out.extend(std::iter::repeat('-').take(self.width.unwrap_or(60).min(60).saturating_sub(head.width())));
                out.push('\n');
                for (name, cell) in self.columns.iter().zip(row) {
                    pad(out, name, *names, false, false);
                    out.push_str(" | ");
                    out.push_str(&cut(&cell.text, self.most_expanded));
                    out.push('\n');
                }
            }
        }
    }
}

/// A count as a person reads it: 3,798,537.
pub fn counted(count: u64) -> String {
    let digits = count.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at) % 3 == 0 {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(json: &str) -> Box<RawValue> {
        RawValue::from_string(json.to_string()).unwrap()
    }

    fn cells(values: &[Option<&str>]) -> Vec<Cell> {
        values.iter().map(|value| cell_of(value.map(raw).as_deref())).collect()
    }

    #[test]
    fn values_are_shown_as_the_reader_wrote_them() {
        assert_eq!(cell_of(Some(&raw("\"caf\\u00e9 \\\"x\\\"\""))), Cell { text: "café \"x\"".into(), right: false });
        assert_eq!(cell_of(Some(&raw("1766286889111324000"))), Cell { text: "1766286889111324000".into(), right: true }, "digit for digit, past what a double holds");
        assert_eq!(cell_of(Some(&raw("0.1000"))).text, "0.1000");
        assert_eq!(cell_of(Some(&raw("true"))), Cell { text: "true".into(), right: false });
        assert_eq!(cell_of(Some(&raw("{\"service.name\":\"cart\"}"))).text, "{\"service.name\":\"cart\"}");
        assert_eq!(cell_of(Some(&raw("null"))).text, "");
        assert_eq!(cell_of(None).text, "");
        assert_eq!(cell_of(Some(&raw("\"two\\nlines\\tand \\u001b[31mred\""))).text, "two\\nlines\\tand \\u{1b}[31mred");
    }

    #[test]
    fn a_table_of_columns() {
        let mut table = Table::new(vec!["service_name".into(), "n".into(), "note".into()], 8, 0, Expanded::Auto, Some(80));
        let mut out = String::new();
        table.push(cells(&[Some("\"cart\""), Some("41"), Some("\"a note that is long\"")]), &mut out);
        table.push(cells(&[Some("\"pay\""), Some("7"), None]), &mut out);
        assert_eq!(out, "", "held until the layout can be chosen");
        table.finish(&mut out);
        assert_eq!(out, " service_name |  n | note\n--------------+----+----------\n cart         | 41 | a note …\n pay          |  7 | \n");
    }

    #[test]
    fn a_table_wider_than_the_terminal_is_a_line_for_each_column() {
        let mut table = Table::new(vec!["timestamp".into(), "body".into()], 64, 0, Expanded::Auto, Some(30));
        let mut out = String::new();
        table.push(cells(&[Some("\"2025-12-21T03:14:49.111324Z\""), Some("\"connection reset by peer\"")]), &mut out);
        table.finish(&mut out);
        assert_eq!(out, "-[ row 1 ]--------------------\ntimestamp | 2025-12-21T03:14:49.111324Z\nbody      | connection reset by peer\n");
        // Not a terminal: columns, however wide.
        let mut piped = Table::new(vec!["timestamp".into(), "body".into()], 64, 0, Expanded::Auto, None);
        let mut out = String::new();
        piped.push(cells(&[Some("\"2025-12-21T03:14:49.111324Z\""), Some("\"connection reset by peer\"")]), &mut out);
        piped.finish(&mut out);
        assert!(out.starts_with(" timestamp                   | body\n"), "{out}");
    }

    #[test]
    fn no_rows_is_a_head_and_rows_past_the_held_keep_the_layout() {
        let mut empty = Table::new(vec!["a".into(), "b".into()], 64, 0, Expanded::Auto, Some(80));
        let mut out = String::new();
        empty.finish(&mut out);
        assert_eq!(out, " a | b\n---+---\n");

        let mut long = Table::new(vec!["n".into()], 64, 0, Expanded::Never, Some(80));
        let mut out = String::new();
        for n in 0..Table::HELD {
            long.push(cells(&[Some(&n.to_string())]), &mut out);
        }
        assert_eq!(out.lines().count(), Table::HELD + 2, "written once the held rows are full");
        long.push(cells(&[Some("123456789")]), &mut out);
        assert!(out.ends_with(" 123456789\n"), "a later row wider than its column is whole and out of line");
    }

    #[test]
    fn nothing_a_terminal_acts_on_or_hides_is_shown_as_itself() {
        assert_eq!(plain("plain words, \u{65e5}\u{672c}\u{8a9e}, \u{e9}"), "plain words, \u{65e5}\u{672c}\u{8a9e}, \u{e9}");
        assert_eq!(plain("a\u{1b}[2Jb\u{9b}31mc\u{7f}d\r\n\te"), "a\\u{1b}[2Jb\\u{9b}31mc\\u{7f}d\\r\\n\\te");
        // Text turned around, and text that takes no room.
        assert_eq!(plain("evil\u{202e}txt.exe \u{2066}x\u{2069} a\u{200b}b\u{200d}c\u{feff}\u{2028}\u{ad}\u{e0041}"), "evil\\u{202e}txt.exe \\u{2066}x\\u{2069} a\\u{200b}b\\u{200d}c\\u{feff}\\u{2028}\\u{ad}\\u{e0041}");
        assert_eq!(plain(&plain("twice\n")), "twice\\n", "and what is shown is shown the same again");

        // In a line of JSON they are JSON's own escapes, and the line says what it said.
        let said = serde_json::json!({"error": "a\u{7f}b\u{85}c\u{9b}d\u{202e}e\u{e0041}f\ng", "kind": "question"});
        let line = json_plain(&said.to_string());
        assert_eq!(line, "{\"error\":\"a\\u007fb\\u0085c\\u009bd\\u202ee\\udb40\\udc41f\\ng\",\"kind\":\"question\"}");
        assert_eq!(serde_json::from_str::<serde_json::Value>(&line).unwrap(), said);
    }

    #[test]
    fn text_for_a_terminal_keeps_its_lines_wherever_its_bytes_break() {
        let text = "a,b\r\n1,\"two\nlines\"\tx\n\u{65e5}\u{672c},\u{1b}[31mred\u{9b}0m \u{202e}over\rwritten\n\u{1f600}\r";
        let want = "a,b\r\n1,\"two\nlines\"\tx\n\u{65e5}\u{672c},\\u{1b}[31mred\\u{9b}0m \\u{202e}over\\rwritten\n\u{1f600}\\r";
        for size in [1, 2, 3, 5, 7, 4096] {
            let mut filter = ForTerminal::default();
            let mut out = Vec::new();
            for part in text.as_bytes().chunks(size) {
                filter.feed(part, &mut out);
            }
            filter.finish(&mut out);
            assert_eq!(String::from_utf8(out).unwrap(), want, "in parts of {size}");
        }
        // Bytes that are not text are shown as not text, and nothing is lost after them.
        let mut filter = ForTerminal::default();
        let mut out = Vec::new();
        filter.feed(b"ok \xff\xfe then \x1b[0m", &mut out);
        filter.finish(&mut out);
        assert_eq!(String::from_utf8(out).unwrap(), "ok \u{fffd}\u{fffd} then \\u{1b}[0m");
    }

    #[test]
    fn width_is_what_a_terminal_shows() {
        assert_eq!(cut("日本語のログ", 7), "日本語…");
        assert_eq!(cut("short", 0), "short");
        let mut out = String::new();
        pad(&mut out, "日本", 6, false, false);
        assert_eq!(out, "日本  ");
        assert_eq!(counted(0), "0");
        assert_eq!(counted(999), "999");
        assert_eq!(counted(1000), "1,000");
        assert_eq!(counted(3_798_537), "3,798,537");
    }
}
