use regex::Regex;

use super::semantic_version::SemanticVersion;
use crate::model::{Condition, FbUser};
use crate::prepared::PreparedCondition;

pub(super) fn condition_matches_prepared(
    condition: &Condition,
    prepared: Option<&PreparedCondition>,
    user: &FbUser,
) -> bool {
    let user_value = user.value_of(&condition.property);
    operator_matches_prepared(user_value, &condition.op, &condition.value, prepared)
}

fn operator_matches_prepared(
    user_value: &str,
    operator: &str,
    rule_value: &str,
    prepared: Option<&PreparedCondition>,
) -> bool {
    match operator {
        "SemVerIsOneOf"
        | "SemVerNotOneOf"
        | "SemVerLessThan"
        | "SemVerLessEqualThan"
        | "SemVerBiggerThan"
        | "SemVerBiggerEqualThan" => {
            semantic_version_matches(user_value, operator, rule_value, prepared)
        }
        "LessThan" => {
            numeric_compare_prepared(user_value, rule_value, prepared, |left, right| left < right)
        }
        "LessEqualThan" => {
            numeric_compare_prepared(user_value, rule_value, prepared, |left, right| {
                left <= right
            })
        }
        "BiggerThan" => {
            numeric_compare_prepared(user_value, rule_value, prepared, |left, right| left > right)
        }
        "BiggerEqualThan" => {
            numeric_compare_prepared(user_value, rule_value, prepared, |left, right| {
                left >= right
            })
        }
        "Equal" => user_value == rule_value,
        "NotEqual" => user_value != rule_value,
        "Contains" => user_value.contains(rule_value),
        "NotContain" => !user_value.contains(rule_value),
        "StartsWith" => user_value.starts_with(rule_value),
        "EndsWith" => user_value.ends_with(rule_value),
        "MatchRegex" => regex_matches(user_value, rule_value, prepared, false),
        "NotMatchRegex" => regex_matches(user_value, rule_value, prepared, true),
        "IsOneOf" => string_set_matches(user_value, rule_value, prepared, false),
        "NotOneOf" => string_set_matches(user_value, rule_value, prepared, true),
        "IsTrue" => user_value.eq_ignore_ascii_case("true"),
        "IsFalse" => user_value.eq_ignore_ascii_case("false"),
        _ => false,
    }
}

/// Checks whether the user's version matches a `SemVer` rule condition.
///
/// The rule value is a JSON array of version strings for membership operators,
/// or a single version for comparisons. Invalid versions and invalid or empty lists
/// never match, including negative membership. Prepared rules use the same semantics.
fn semantic_version_matches(
    user_value: &str,
    operator: &str,
    rule_value: &str,
    prepared: Option<&PreparedCondition>,
) -> bool {
    let Some(user) = SemanticVersion::parse(user_value) else {
        return false;
    };
    if matches!(operator, "SemVerIsOneOf" | "SemVerNotOneOf") {
        // Invalid or empty lists never match, even for SemVerNotOneOf.
        let parsed;
        let versions = if let Some(PreparedCondition::SemanticVersions(versions)) = prepared {
            versions.as_ref()
        } else {
            parsed = SemanticVersion::parse_list(rule_value);
            parsed.as_ref()
        };
        let Some(versions) = versions else {
            return false;
        };
        // Compare versions rather than raw strings: "4", "4.0.0", and "4.0.0+build.1"
        // are equal because missing components default to zero and build metadata is ignored.
        let matched = versions.iter().any(|version| user.compare(version).is_eq());
        return matched != (operator == "SemVerNotOneOf");
    }
    // <, <=, >, and >= compare against a single version.
    let parsed;
    let rule = if let Some(PreparedCondition::SemanticVersion(version)) = prepared {
        version.as_ref()
    } else {
        parsed = SemanticVersion::parse(rule_value);
        parsed.as_ref()
    };
    let Some(rule) = rule else {
        return false;
    };
    // compare handles numeric components and pre-release identifiers. Map the ordering
    // of the user's version relative to the rule's version to the requested operator.
    let comparison = user.compare(rule);
    match operator {
        "SemVerLessThan" => comparison.is_lt(),
        "SemVerLessEqualThan" => comparison.is_le(),
        "SemVerBiggerThan" => comparison.is_gt(),
        "SemVerBiggerEqualThan" => comparison.is_ge(),
        _ => false,
    }
}

fn numeric_compare_prepared(
    user_value: &str,
    rule_value: &str,
    prepared: Option<&PreparedCondition>,
    compare: impl FnOnce(f64, f64) -> bool,
) -> bool {
    match prepared {
        Some(PreparedCondition::Numeric(Some(rule_number))) => user_value
            .parse::<f64>()
            .ok()
            .filter(|number| number.is_finite())
            .is_some_and(|user_number| compare(user_number, *rule_number)),
        Some(PreparedCondition::Numeric(None)) => false,
        _ => numeric_compare(user_value, rule_value, compare),
    }
}

fn regex_matches(
    user_value: &str,
    rule_value: &str,
    prepared: Option<&PreparedCondition>,
    negate: bool,
) -> bool {
    let matched = match prepared {
        Some(PreparedCondition::Regex(Some(regex))) => regex.is_match(user_value),
        Some(PreparedCondition::Regex(None)) => return false,
        _ => {
            let Ok(regex) = Regex::new(rule_value) else {
                return false;
            };
            regex.is_match(user_value)
        }
    };
    matched != negate
}

fn string_set_matches(
    user_value: &str,
    rule_value: &str,
    prepared: Option<&PreparedCondition>,
    negate: bool,
) -> bool {
    let contains = match prepared {
        Some(PreparedCondition::StringSet(Some(values))) => values.contains(user_value),
        Some(PreparedCondition::StringSet(None)) => return false,
        _ => {
            let Some(values) = string_list(rule_value) else {
                return false;
            };
            values.iter().any(|value| value == user_value)
        }
    };
    contains != negate
}

fn numeric_compare(
    user_value: &str,
    rule_value: &str,
    compare: impl FnOnce(f64, f64) -> bool,
) -> bool {
    let (Ok(user_number), Ok(rule_number)) = (user_value.parse::<f64>(), rule_value.parse::<f64>())
    else {
        return false;
    };
    user_number.is_finite() && rule_number.is_finite() && compare(user_number, rule_number)
}

fn string_list(value: &str) -> Option<Vec<String>> {
    serde_json::from_str(value).ok()
}

#[cfg(test)]
mod tests {
    use super::operator_matches_prepared;
    use crate::{model::Condition, prepared::PreparedCondition};

    fn assert_semver(user: &str, op: &str, rule: &str, expected: bool) {
        let prepared = PreparedCondition::new(&Condition {
            property: "appVersion".to_owned(),
            op: op.to_owned(),
            value: rule.to_owned(),
        });
        for preparation in [None, Some(&prepared)] {
            assert_eq!(
                operator_matches_prepared(user, op, rule, preparation),
                expected,
                "{user:?} {op} {rule:?}, prepared={preparation:?}"
            );
        }
    }

    #[test]
    fn semver_operators_match_with_and_without_preparation() {
        for (user, comparison) in [
            ("1", -1),
            ("2", 0),
            ("2+build.1", 0),
            ("3", 1),
            ("2-beta.1", -1),
        ] {
            for (op, expected) in [
                ("SemVerLessThan", comparison < 0),
                ("SemVerLessEqualThan", comparison <= 0),
                ("SemVerBiggerThan", comparison > 0),
                ("SemVerBiggerEqualThan", comparison >= 0),
            ] {
                assert_semver(user, op, "2.0", expected);
            }
            assert_semver(user, "SemVerIsOneOf", r#"["2.0","4"]"#, comparison == 0);
            assert_semver(user, "SemVerNotOneOf", r#"["2.0","4"]"#, comparison != 0);
        }
    }

    #[test]
    fn semver_invalid_inputs_never_match_even_when_negated() {
        for invalid in ["", "invalid", "01.2.3", "１.2.3", "4\n"] {
            for op in [
                "SemVerLessThan",
                "SemVerLessEqualThan",
                "SemVerBiggerThan",
                "SemVerBiggerEqualThan",
            ] {
                assert_semver(invalid, op, "4", false);
                assert_semver("4", op, invalid, false);
            }
            for op in ["SemVerIsOneOf", "SemVerNotOneOf"] {
                assert_semver(invalid, op, r#"["4"]"#, false);
            }
        }
        for invalid in [
            "[]",
            "null",
            "[1]",
            "[null]",
            r#"["1.2","bad"]"#,
            r#"["4","bad"]"#,
            r#"["bad","4"]"#,
            "bad",
            "{}",
            r#""4""#,
        ] {
            for op in ["SemVerIsOneOf", "SemVerNotOneOf"] {
                assert_semver("4", op, invalid, false);
            }
        }
    }

    fn operator_matches(user_value: &str, operator: &str, rule_value: &str) -> bool {
        operator_matches_prepared(user_value, operator, rule_value, None)
    }

    #[test]
    fn operators_match_all_dotnet_condition_matcher_fixtures() {
        // Copied from ConditionMatcherTests.cs at the pinned .NET protocol revision.
        let fixtures = [
            ("10", "BiggerThan", "9", true),
            ("10", "BiggerThan", "11", false),
            ("10", "BiggerEqualThan", "10", true),
            ("10", "BiggerEqualThan", "11", false),
            ("10", "LessThan", "11", true),
            ("10", "LessThan", "9", false),
            ("10", "LessEqualThan", "10", true),
            ("10", "LessEqualThan", "9", false),
            ("v1.0.0", "Equal", "v1.0.0", true),
            ("v1.1.0", "Equal", "v1.0.0", false),
            ("v1.1.0", "NotEqual", "v1.1.0", false),
            ("v1.1.0", "NotEqual", "v1.0.0", true),
            ("vvip", "Contains", "vip", true),
            ("vvip", "Contains", "sv", false),
            ("svip", "NotContain", "vv", true),
            ("svip", "NotContain", "vip", false),
            ("abc", "StartsWith", "ab", true),
            ("abc", "StartsWith", "b", false),
            ("abc", "EndsWith", "bc", true),
            ("abc", "EndsWith", "cd", false),
            ("color", "MatchRegex", "colou?r", true),
            ("colour", "MatchRegex", "colorr?", false),
            ("colouur", "NotMatchRegex", "colou?r", true),
            ("color", "NotMatchRegex", "colou?r", false),
            ("a", "IsOneOf", "[\"a\", \"b\"]", true),
            ("c", "IsOneOf", "[\"a\", \"b\"]", false),
            ("c", "NotOneOf", "[\"a\", \"b\"]", true),
            ("a", "NotOneOf", "[\"a\", \"b\"]", false),
            ("true", "IsTrue", "", true),
            ("TRue", "IsTrue", "", true),
            ("false", "IsFalse", "", true),
            ("falSE", "IsFalse", "", true),
            ("not-true-string", "IsTrue", "", false),
            ("not-false-string", "IsFalse", "", false),
        ];

        for (user, operator, rule, expected) in fixtures {
            let actual = operator_matches(user, operator, rule);
            println!(
                "condition user={user:?} operator={operator} rule={rule:?} expected={expected} actual={actual}"
            );
            assert_eq!(
                actual, expected,
                "unexpected result for {user:?} {operator} {rule:?}"
            );
        }
    }

    #[test]
    fn malformed_and_unknown_operators_are_non_matches() {
        let fixtures = [
            ("a", "NotMatchRegex", "["),
            ("a", "NotOneOf", "not-json"),
            ("a", "IsOneOf", "null"),
            ("NaN", "BiggerThan", "0"),
            ("1", "BiggerThan", "NaN"),
            ("inf", "LessThan", "1"),
            ("a", "UnknownOperator", "a"),
        ];

        for (user, operator, rule) in fixtures {
            assert!(!operator_matches(user, operator, rule));
        }
    }
}
