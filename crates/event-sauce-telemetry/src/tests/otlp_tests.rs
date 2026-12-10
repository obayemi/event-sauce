use super::*;

#[test]
fn an_unset_endpoint_leaves_the_export_off() {
    assert!(!enabled(None));
}

#[test]
fn a_blank_endpoint_leaves_the_export_off() {
    assert!(!enabled(Some("")));
    assert!(!enabled(Some("  ")));
}

#[test]
fn a_set_endpoint_turns_the_export_on() {
    assert!(enabled(Some("https://collector.internal:4318")));
}

#[test]
fn the_configured_version_overrides_the_given_one() {
    assert_eq!(service_version(Some(" abc123 "), "0.1.0"), "abc123");
}

#[test]
fn a_missing_or_blank_version_falls_back_to_the_given_one() {
    assert_eq!(service_version(None, "0.1.0"), "0.1.0");
    assert_eq!(service_version(Some(" "), "0.1.0"), "0.1.0");
}
