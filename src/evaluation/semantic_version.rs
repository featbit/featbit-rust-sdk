use std::cmp::Ordering;

/// Parses and compares versions using `SemVer` 2.0 rules.
///
/// As an extension to the standard, missing minor and patch numbers default to zero,
/// including versions with suffixes: `4-beta.1` is treated as `4.0.0-beta.1`.
/// See <https://semver.org/>, especially section 11 for version comparison rules.
#[derive(Clone, Debug)]
pub(crate) struct SemanticVersion {
    // Major, minor and patch components, e.g. "4.2" becomes ["4", "2", "0"].
    components: [String; 3],
    // Dot-separated pre-release identifiers, e.g. "beta.1" becomes ["beta", "1"];
    // empty for a release without a pre-release suffix.
    prerelease: Vec<String>,
}

impl SemanticVersion {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        // Validate build metadata, but do not retain it: it does not affect precedence.
        let version = if let Some((version, build)) = value.split_once('+') {
            if !build.split('.').all(valid_identifier) {
                return None;
            }
            version
        } else {
            value
        };
        let (core, prerelease) = version
            .split_once('-')
            .map_or((version, None), |(core, pre)| (core, Some(pre)));
        let mut parts = core.split('.');
        let major = parts.next()?;
        let minor = parts.next().unwrap_or("0");
        let patch = parts.next().unwrap_or("0");
        if parts.next().is_some() || ![major, minor, patch].into_iter().all(valid_number) {
            return None;
        }
        let prerelease = match prerelease {
            Some(pre) => pre
                .split('.')
                .map(|identifier| {
                    (valid_identifier(identifier)
                        && (!numeric(identifier) || valid_number(identifier)))
                    .then(|| identifier.to_owned())
                })
                .collect::<Option<Vec<_>>>()?,
            None => Vec::new(),
        };
        Some(Self {
            components: [major.to_owned(), minor.to_owned(), patch.to_owned()],
            prerelease,
        })
    }

    pub(crate) fn parse_list(value: &str) -> Option<Vec<Self>> {
        // Validate every entry before matching. Invalid or empty lists must not become
        // matches through the negative membership operator.
        let values: Vec<String> = serde_json::from_str(value).ok()?;
        if values.is_empty() {
            return None;
        }
        values.iter().map(|value| Self::parse(value)).collect()
    }

    /// Compares this version with another parsed version.
    ///
    /// Returns `Less`, `Equal`, or `Greater` according to version precedence.
    /// Build metadata does not affect precedence: `1.0.0+build.1` and `1.0.0+build.2`
    /// compare equally.
    pub(crate) fn compare(&self, other: &Self) -> Ordering {
        // Compare major, minor and patch numerically, in that order. The first difference wins:
        // 2.0.0 > 1.99.99, 1.10.0 > 1.9.99, and 1.2.4 > 1.2.3.
        // Parsed numeric components have no leading zeroes, so compare_number can compare them
        // without converting to a fixed-width integer or risking numeric overflow.
        for (left, right) in self.components.iter().zip(&other.components) {
            let order = compare_number(left, right);
            if order != Ordering::Equal {
                return order;
            }
        }
        // With identical major/minor/patch components, a release without a pre-release suffix
        // has higher precedence than a pre-release: 1.0.0 > 1.0.0-beta.
        // Boolean comparison uses true > false; if neither has a suffix, both are true and equal.
        if self.prerelease.is_empty() || other.prerelease.is_empty() {
            return self.prerelease.is_empty().cmp(&other.prerelease.is_empty());
        }
        // Both versions have pre-release suffixes. Compare their dot-separated identifiers
        // from left to right, stopping at the first difference (e.g. "beta.2" => ["beta", "2"]).
        for (left, right) in self.prerelease.iter().zip(&other.prerelease) {
            // Two numeric identifiers compare numerically: beta.2 < beta.10.
            // A numeric identifier has lower precedence than a non-numeric one: 1 < alpha.
            // Two non-numeric identifiers compare by ordinal character order, case-sensitively:
            // alpha < beta and A < a. Parsing restricts identifiers to ASCII letters, digits and '-'.
            let order = match (numeric(left), numeric(right)) {
                (true, true) => compare_number(left, right),
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => left.cmp(right),
            };
            if order != Ordering::Equal {
                return order;
            }
        }
        // All shared identifiers are equal. The longer suffix has higher precedence:
        // 1.0.0-alpha < 1.0.0-alpha.1. Equal lengths mean equal version precedence.
        self.prerelease.len().cmp(&other.prerelease.len())
    }
}

fn numeric(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn valid_number(value: &str) -> bool {
    numeric(value) && (value.len() == 1 || !value.starts_with('0'))
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

fn compare_number(left: &str, right: &str) -> Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

#[cfg(test)]
mod tests {
    use super::SemanticVersion;

    #[test]
    fn evaluation_server_format_fixtures() {
        for value in [
            "1.2",
            "0",
            "4-beta.1",
            "4+build.2",
            "4-beta.1+build.2",
            "4.2-beta+build",
            "1.2.3",
            "1.2.3-beta.2+build.01",
            "1.2.3-01a",
            "1.2-beta",
            "1--",
        ] {
            assert!(SemanticVersion::parse(value).is_some(), "{value:?}");
        }
        for value in [
            "",
            "04",
            "4.",
            "4..0",
            "4.01",
            "4-01",
            "4-",
            "4+",
            "4-beta..1",
            "4+build..1",
            "4\n",
            "1.2.3.4",
            "v1.2.3",
            " 1.2.3",
            "1.2.3 ",
            "^1.2.3",
            "１.2.3",
            "1+foo+bar",
            "1-é",
            "1.2.03",
            "1-0.01",
        ] {
            assert!(SemanticVersion::parse(value).is_none(), "{value:?}");
        }
        assert!(SemanticVersion::parse(&format!("{}.0.0", "1".repeat(257))).is_some());
        assert_eq!(
            SemanticVersion::parse_list(&serde_json::to_string(&vec!["1.2"; 101]).unwrap())
                .unwrap()
                .len(),
            101
        );
    }

    #[test]
    fn evaluation_server_precedence_fixtures() {
        for (left, right, expected) in [
            ("4", "4.0.0", 0),
            ("4.0", "4", 0),
            ("4-beta.1", "4.0.0-beta.1", 0),
            ("4+build.2", "4.0.0", 0),
            ("4.2-beta+build", "4.2.0-beta", 0),
            ("4-beta.1", "4", -1),
            ("4", "3.99.99", 1),
            ("1.10.0", "1.9.0", 1),
            ("1.2.0-beta.2", "1.2.0-beta.10", -1),
            ("1.3.0-beta.1", "1.2.0", 1),
            ("1.2.0-1", "1.2.0-alpha", -1),
            ("1.2.0-alpha", "1.2.0-alpha.1", -1),
            ("1.2.0-A", "1.2.0-a", -1),
            ("99999999999999999999.0.0", "99999999999999999998.0.0", 1),
            ("1-99999999999999999999", "1-99999999999999999998", 1),
            ("1+001", "1+002", 0),
        ] {
            let a = SemanticVersion::parse(left).unwrap();
            let b = SemanticVersion::parse(right).unwrap();
            assert_eq!(a.compare(&b), expected.cmp(&0), "{left} vs {right}");
            assert_eq!(b.compare(&a), 0.cmp(&expected));
        }
        let ordered = [
            "1.0.0-alpha",
            "1.0.0-alpha.1",
            "1.0.0-alpha.beta",
            "1.0.0-beta",
            "1.0.0-beta.2",
            "1.0.0-beta.11",
            "1.0.0-rc.1",
            "1.0.0",
        ];
        for pair in ordered.windows(2) {
            assert!(SemanticVersion::parse(pair[0])
                .unwrap()
                .compare(&SemanticVersion::parse(pair[1]).unwrap())
                .is_lt());
        }
    }
}
