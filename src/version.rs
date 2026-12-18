//! Which release a program is.

use std::sync::OnceLock;

/// The release's number.
pub const NUMBER: &str = env!("CARGO_PKG_VERSION");

/// The commit the program was built from, where the build was told it
/// (`SIGLAKE_COMMIT`, as the image's build and the release's are).
pub fn commit() -> Option<&'static str> {
    option_env!("SIGLAKE_COMMIT").filter(|commit| !commit.is_empty())
}

/// The number, and the commit when it is known: what `--version` prints.
pub fn version() -> &'static str {
    static VERSION: OnceLock<String> = OnceLock::new();
    VERSION.get_or_init(|| match commit() {
        Some(commit) => format!("{NUMBER} ({commit})"),
        None => NUMBER.to_string(),
    })
}

/// The line of `/metrics` that says it, under `prefix`: a 1 with the
/// number and the commit as its labels, as Prometheus's own programs do.
pub fn metric(prefix: &str) -> String {
    format!("{prefix}_build_info{{version=\"{NUMBER}\",commit=\"{}\"}} 1\n", commit().unwrap_or(""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_program_says_which_release_it_is() {
        assert!(version().starts_with(NUMBER) && !NUMBER.is_empty());
        let line = metric("siglake");
        assert!(line.starts_with(&format!("siglake_build_info{{version=\"{NUMBER}\",commit=\"")) && line.ends_with("\"} 1\n"), "{line}");
    }
}
