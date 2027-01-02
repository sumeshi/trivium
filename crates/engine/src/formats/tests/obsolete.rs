use super::{builtin, CompiledFormat, FormatDefinition};

fn ip_pattern_before_sentence_periods(definition: &FormatDefinition) -> String {
    definition
        .pattern
        .replace(r#"|\.(?:\z|[\s"')\]}>;,!?])"#, "")
        .replace(
            r"|[0-9A-Fa-f]{0,4}:(?:[0-9A-Fa-f:.]*[0-9A-Fa-f:])?",
            r"|[0-9A-Fa-f]{0,4}:[0-9A-Fa-f:.]*",
        )
}

fn assert_obsolete_pattern(definition: &FormatDefinition) {
    let error = CompiledFormat::new(definition).unwrap_err().to_string();
    assert!(error.contains("obsolete built-in definition"), "{error}");
    assert!(
        error.contains("Recreate this rule or extraction"),
        "{error}"
    );
}

#[test]
fn previous_ip_mac_and_path_rules_are_rejected() {
    for id in [
        "ipv4",
        "ipv6",
        "mac",
        "windows-path",
        "unc-path",
        "posix-path",
    ] {
        let mut previous = builtin(id).clone();
        previous.examples = None;
        previous.pattern = match id {
            "ipv4" | "ipv6" => ip_pattern_before_sentence_periods(&previous),
            "mac" => previous
                .pattern
                .replacen(r"[^\p{L}\p{N}_.\-]", r"[^\p{L}\p{N}_.:\-]", 1),
            _ => previous.pattern.replace(r#"\s"'<>|,;"#, r#"\s"',;"#),
        };
        assert_obsolete_pattern(&previous);
        if id == "ipv6" {
            previous.pattern =
                previous
                    .pattern
                    .replacen(r"[^\p{L}\p{N}_.%/\[\]]", r"[^\p{L}\p{N}_:.%/\[\]]", 1);
            assert_obsolete_pattern(&previous);
        }
    }
}

#[test]
fn previous_url_rules_and_their_copies_are_rejected() {
    let current = builtin("url");
    let mut previous = current.clone();
    let (path, query_and_fragment) = current.pattern.split_once(r"(?:\?").unwrap();
    previous.pattern = format!(
        "{path}(?:\\?{}",
        query_and_fragment.replace(r"|'[\p{L}\p{N}/]", r"|'[\p{L}\p{N}]"),
    );
    previous.examples = None;
    let mut pre_path = previous.clone();
    pre_path.pattern = pre_path
        .pattern
        .replace(r"|'[\p{L}\p{N}/]", r"|'[\p{L}\p{N}]");
    let mut earlier = pre_path.clone();
    earlier.pattern = earlier
        .pattern
        .replace(r"|'[\p{L}\p{N}]", "")
        .replace(r#"[^\s<>"()]*"#, r#"[^\s<>"'()]*"#)
        .replace(r#"[^\s<>"\[\]]*"#, r#"[^\s<>"'\[\]]*"#);
    let mut older = earlier.clone();
    older.pattern = older
        .pattern
        .replacen(r#"[^\s<>"'()\[\]{}?#]"#, r#"[^\s<>"'()\[\]{},;?#]"#, 1);

    older.id = "saved-url-copy".into();
    for format in [previous, pre_path, earlier, older] {
        assert_obsolete_pattern(&format);
    }
}
