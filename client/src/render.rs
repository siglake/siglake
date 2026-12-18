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

/// Text on one line: a line end, a tab and every other control character
/// written as its escape, so that a row stays a row and a terminal is sent
/// nothing that moves its cursor or changes its colours.
pub fn plain(text: &str) -> String {
    if !text.chars().any(char::is_control) {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => out.push(c),
        }
    }
    out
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
