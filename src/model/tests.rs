use super::{Fallthrough, FeatureFlag, Segment};

#[test]
fn condition_operator_accepts_missing_null_and_strings_but_rejects_other_types() {
    for (json, expected) in [
        ("{}", ""),
        (r#"{"op":null}"#, ""),
        (r#"{"op":""}"#, ""),
        (r#"{"op":"Equal"}"#, "Equal"),
    ] {
        let condition: super::Condition = serde_json::from_str(json).unwrap();
        assert_eq!(condition.op, expected);
    }
    assert!(serde_json::from_str::<super::Condition>(r#"{"op":42}"#).is_err());
}

// Keep programmatic construction consistent with legacy wire data that omits this field.
impl Default for FeatureFlag {
    fn default() -> Self {
        Self {
            id: String::new(),
            key: String::new(),
            updated_at: 0,
            variation_type: String::new(),
            variations: Vec::new(),
            target_users: Vec::new(),
            rules: Vec::new(),
            is_enabled: false,
            insights_enabled: true,
            disabled_variation_id: String::new(),
            fallthrough: Fallthrough::default(),
            is_archived: false,
        }
    }
}

const DOTNET_FLAG_JSON: &str = include_str!("fixtures/dotnet-one-flag.json");
const DOTNET_SEGMENT_JSON: &str = include_str!("fixtures/dotnet-one-segment.json");

#[test]
fn feature_flag_deserializes_from_pinned_dotnet_wire_fixture() {
    let flag: FeatureFlag =
        serde_json::from_str(DOTNET_FLAG_JSON).expect(".NET flag fixture should deserialize");

    assert_eq!(flag.id, "174c7138-426d-4434-8a91-af8c00306de3");
    assert_eq!(flag.key, "example");
    assert_eq!(flag.updated_at, 1_674_871_495_616);
    assert_eq!(flag.variation_type, "boolean");
    assert_eq!(flag.variations.len(), 2);
    assert_eq!(flag.variations[0].value, "true");
    assert_eq!(flag.target_users.len(), 2);
    assert_eq!(flag.target_users[0].key_ids.len(), 10);
    assert_eq!(flag.rules.len(), 2);
    assert_eq!(flag.rules[0].dispatch_key, None);
    assert_eq!(flag.rules[0].conditions.len(), 2);
    assert_eq!(flag.rules[1].dispatch_key.as_deref(), Some("keyId"));
    assert_eq!(flag.rules[1].variations[0].rollout, [0.0, 0.2]);
    assert_eq!(flag.disabled_variation_id, flag.variations[1].id);
    assert!(flag.is_enabled);
    assert!(!flag.is_archived);
}

#[test]
fn segment_deserializes_from_pinned_dotnet_wire_fixture() {
    let segment: Segment =
        serde_json::from_str(DOTNET_SEGMENT_JSON).expect(".NET segment fixture should deserialize");

    assert_eq!(segment.id, "0779d76b-afc6-4886-ab65-af8c004273ad");
    assert_eq!(segment.updated_at, 1_674_885_283_583);
    assert_eq!(segment.included.len(), 10);
    assert_eq!(segment.excluded.len(), 5);
    assert_eq!(segment.rules.len(), 1);
    assert_eq!(segment.rules[0].conditions.len(), 4);
    assert_eq!(segment.rules[0].conditions[0].op, "LessEqualThan");
    assert_eq!(segment.rules[0].conditions[3].op, "IsTrue");
    assert!(!segment.is_archived);
}

#[test]
fn updated_at_accepts_protocol_integer_and_rejects_malformed_shapes() {
    let integer = r#"{"key":"flag","updatedAt":123}"#;
    let flag: FeatureFlag = serde_json::from_str(integer).expect("integer version should parse");
    assert_eq!(flag.updated_at, 123);

    for invalid in [
        r#"{"key":"flag","updatedAt":"not-a-date"}"#,
        r#"{"key":"flag","updatedAt":1.5}"#,
        r#"{"key":"flag","updatedAt":null}"#,
        r#"{"key":"flag","updatedAt":{}}"#,
    ] {
        assert!(serde_json::from_str::<FeatureFlag>(invalid).is_err());
    }
}

#[test]
fn insights_only_explicit_false_disables_collection() {
    assert!(FeatureFlag::default().insights_enabled);
    let missing: FeatureFlag = serde_json::from_str("{}").unwrap();
    assert!(missing.insights_enabled);
    for (value, enabled) in [
        ("false", false),
        ("true", true),
        ("null", true),
        ("0", true),
        (r#""false""#, true),
        ("[]", true),
        ("{}", true),
    ] {
        let json = format!(r#"{{"insightsEnabled":{value}}}"#);
        let flag: FeatureFlag = serde_json::from_str(&json).unwrap();
        assert_eq!(flag.insights_enabled, enabled, "{value}");
    }
}

#[test]
fn obsolete_experiment_metadata_is_ignored() {
    let expected: FeatureFlag = serde_json::from_str(DOTNET_FLAG_JSON).unwrap();
    for metadata in [serde_json::Value::Null, serde_json::json!({"unused": true})] {
        let mut wire: serde_json::Value = serde_json::from_str(DOTNET_FLAG_JSON).unwrap();
        wire["exptIncludeAllTargets"] = metadata.clone();
        wire["fallthrough"]["includedInExpt"] = metadata.clone();
        for variation in wire["fallthrough"]["variations"].as_array_mut().unwrap() {
            variation["exptRollout"] = metadata.clone();
        }
        for rule in wire["rules"].as_array_mut().unwrap() {
            rule["includedInExpt"] = metadata.clone();
            for variation in rule["variations"].as_array_mut().unwrap() {
                variation["exptRollout"] = metadata.clone();
            }
        }
        let actual: FeatureFlag = serde_json::from_value(wire).unwrap();
        assert_eq!(actual, expected);
    }
}
