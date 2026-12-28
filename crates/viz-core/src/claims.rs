// SPDX-License-Identifier: MIT OR Apache-2.0

//! Claim pattern normalization and overlap detection. Claims are leases on
//! path patterns; overlap detection is deliberately conservative (a false
//! conflict costs a click, a missed conflict costs a collision).

use globset::Glob;

/// Lease length granted at spawn and renewed at every turn start. Terminal
/// transitions release claims outright, so this only bounds crashed leases.
pub const CLAIM_LEASE_MINUTES: i64 = 60;

/// Platform-neutral, case-stable claim pattern text.
///
/// Normalizes separators, collapses redundant slashes, strips leading `/` and
/// `.` segments, and resolves lexical `..` segments so equivalent paths such
/// as `/src//auth/../auth/**` and `src/auth/**` cannot bypass overlap checks.
pub fn normalize_pattern(pattern: &str) -> String {
    let raw = pattern.trim().replace('\\', "/");
    let mut parts: Vec<&str> = Vec::new();
    for seg in raw.split('/') {
        match seg {
            "" | "." => continue,
            ".." => {
                let _ = parts.pop();
            }
            other => parts.push(other),
        }
    }
    let normalized = parts.join("/");
    if cfg!(windows) {
        // Windows paths are case-insensitive; store claims lowercased so
        // src/Auth and src/auth cannot silently coexist.
        normalized.to_lowercase()
    } else {
        normalized
    }
}

/// Whether two normalized patterns can cover a common path.
pub fn patterns_overlap(left: &str, right: &str) -> bool {
    let left_prefix = literal_prefix(left);
    let right_prefix = literal_prefix(right);
    if prefix_contains(&left_prefix, &right_prefix) || prefix_contains(&right_prefix, &left_prefix)
    {
        return true;
    }
    glob_matches(left, &right_prefix) || glob_matches(right, &left_prefix)
}

/// The literal path segment prefix before the first glob metacharacter.
fn literal_prefix(pattern: &str) -> String {
    let cut = pattern.find(['*', '?', '[', '{']).unwrap_or(pattern.len());
    let literal = &pattern[..cut];
    // Trim back to a whole-segment boundary so "src/au" (from "src/au*")
    // does not pretend to be the directory "src/au", and top-level globs like
    // "fo*.rs" trim back to "" rather than leaving a partial segment "fo".
    let literal = if cut < pattern.len() {
        match literal.rfind('/') {
            Some(index) => &literal[..index],
            None => "",
        }
    } else {
        literal
    };
    literal.trim_end_matches('/').to_string()
}

/// Boundary-aware containment: "src/auth" contains "src/auth/session.ts" but
/// not "src/authx".
fn prefix_contains(container: &str, contained: &str) -> bool {
    if container.is_empty() {
        return true;
    }
    contained == container || contained.starts_with(&format!("{container}/"))
}

fn glob_matches(pattern: &str, path: &str) -> bool {
    if path.is_empty() {
        return false;
    }
    let Ok(glob) = Glob::new(pattern) else {
        return false;
    };
    glob.compile_matcher().is_match(path)
}

#[cfg(test)]
mod tests {
    use super::{normalize_pattern, patterns_overlap};

    #[test]
    fn overlap_matrix() {
        let cases = [
            ("src/auth", "src/auth/**", true),
            ("src/auth/session.ts", "src/auth/**", true),
            ("src/auth", "src/billing", false),
            ("src/auth", "src/authx", false),
            ("src/**/auth.ts", "src/lib/auth.ts", true),
            ("src/au*", "src/auth/session.ts", true),
            ("docs/**", "src/**", false),
            ("**", "src/main.rs", true),
            ("fo*.rs", "foo*.rs", true),
            ("Cargo*.toml", "C*.toml", true),
        ];
        for (left, right, expected) in cases {
            assert_eq!(patterns_overlap(left, right), expected, "{left} vs {right}");
            assert_eq!(
                patterns_overlap(right, left),
                expected,
                "{right} vs {left} (symmetric)"
            );
        }
    }

    #[test]
    fn normalization_is_platform_neutral() {
        assert_eq!(normalize_pattern(".\\src\\auth\\**"), "src/auth/**");
        assert_eq!(normalize_pattern("/src//auth/../auth/**"), "src/auth/**");
        assert_eq!(normalize_pattern("./a/./b/../c"), "a/c");
        assert!(patterns_overlap(
            &normalize_pattern("/src//auth/**"),
            &normalize_pattern("src/billing/../auth/session.ts")
        ));
        if cfg!(windows) {
            assert_eq!(normalize_pattern("SRC/Auth/**"), "src/auth/**");
        }
    }
}
