use serde_json::json;

use super::*;

fn definition(pattern: &str, capture: Option<&str>) -> FormatDefinition {
    serde_json::from_value(json!({"id":"test-pattern","name":"Test",
        "pattern":pattern,"valueGroup":capture}))
    .unwrap()
}

fn builtin(id: &str) -> &'static FormatDefinition {
    catalog::definitions()
        .unwrap()
        .iter()
        .find(|d| d.id == id)
        .unwrap()
}

fn check_copy(id: &str, text: &str, expected: &[&str]) -> CompiledFormat {
    let mut definition = builtin(id).clone();
    definition.id = "copy".into();
    check(&definition, text, expected)
}

fn check(definition: &FormatDefinition, text: &str, expected: &[&str]) -> CompiledFormat {
    let matcher = CompiledFormat::new(definition).unwrap();
    let found = matcher.occurrences(text).collect::<Vec<_>>();
    assert_eq!(
        found.iter().map(|hit| hit.value).collect::<Vec<_>>(),
        expected,
        "{}: {text}",
        definition.id
    );
    for hit in found {
        assert_eq!(&text[hit.start..hit.end], hit.value);
        assert!(matcher
            .has_match_with_check(text, Some(hit.value), &mut || Ok(()))
            .unwrap());
    }
    matcher
}

#[test]
fn validation_reuses_only_exact_builtin_snapshots() {
    let mut definition = catalog::definitions().unwrap()[0].clone();
    catalog::validate_definition(&definition).unwrap();
    definition.examples = Some(vec![FormatExample {
        text: String::new(),
        values: vec!["missing".into()],
    }]);
    assert!(catalog::validate_definition(&definition).is_err());
    definition.examples = None;
    definition.pattern = "(".into();
    assert!(catalog::validate_definition(&definition).is_err());
}

#[test]
fn captured_values_reuse_delimiters_and_retain_utf8_cell_offsets() {
    let matcher = CompiledFormat::new(&definition(
        r"(?:\A|[ ,])(?P<value>[A-Z]+)(?:[ ,]|\z)",
        Some("value"),
    ))
    .unwrap();
    let text = "日本 AA,BB,AA 日本";
    let found: Vec<_> = matcher.occurrences(text).collect();
    assert_eq!(
        found.iter().map(|value| value.value).collect::<Vec<_>>(),
        ["AA", "BB", "AA"]
    );
    assert_eq!(
        found
            .iter()
            .map(|value| (value.start, value.end))
            .collect::<Vec<_>>(),
        [(7, 9), (10, 12), (13, 15)]
    );
    for value in &found {
        assert_eq!(&text[value.start..value.end], value.value);
    }
    assert!(matcher.has_match(text, Some("AA")));
    assert!(
        !matcher.has_match(text, Some("A")),
        "reverse filtering compares entire captured values"
    );
    assert_eq!(text, "日本 AA,BB,AA 日本");
}

#[test]
fn capture_groups_do_not_reuse_words_consumed_by_the_match() {
    let matcher =
        CompiledFormat::new(&definition(r"(?P<value>[a-z]+) [a-z]+", Some("value"))).unwrap();
    let text = "alpha beta gamma";
    let found: Vec<_> = matcher.occurrences(text).map(|found| found.value).collect();
    assert_eq!(found, ["alpha"]);
    assert!(!matcher.has_match(text, Some("beta")));
}

mod fields;
mod obsolete;

#[test]
fn builtin_ipv6_matches_colon_delimited_brackets_without_accepting_bare_suffixes() {
    let text = "destination:[2001:db8::1]:443, dest:[::] plain=::1 invalid=12345::1";
    let matcher = check(builtin("ipv6"), text, &["[2001:db8::1]:443", "[::]", "::1"]);
    for malformed in [
        "dst:2001:db8::1 invalid=12345::1",
        "outside=:::[::1]",
        "outside=2001:db8::[::1]",
        "outside=2001:db8:[::1]",
        "outside=fe80::1%eth0:[::1]",
        "outside=[2001:db8::1]:[::1]",
    ] {
        assert!(!matcher.has_match(malformed, None), "{malformed}");
    }
    let mut custom = definition(r":(?P<value>2001:db8::1)", Some("value"));
    custom.id = "ipv6".into();
    custom.validation = Some(FormatValidation::Ipv6Like);
    let matcher = CompiledFormat::new(&custom).unwrap();
    assert!(matcher.has_match("dst:2001:db8::1", Some("2001:db8::1")));
}

#[test]
fn url_ip_hosts_stop_before_paths_but_standalone_cidr_stays_intact() {
    for (id, host, endpoint, cidr) in [
        ("ipv4", "192.0.2.1", "192.0.2.1:443", "192.0.2.1/24"),
        (
            "ipv6",
            "[2001:db8::1]",
            "[2001:db8::1]:443",
            "2001:db8::/64",
        ),
    ] {
        let urls = format!(
            "→ https://{host}/24?format=json,http://{endpoint}/login HXXPS[:]//user@{host}/"
        );
        let text = format!(
            "{urls} {cidr} {host}/bad https://{host}:65536/ url=https://{endpoint}|user=me@{host}/test"
        );
        let matcher = check_copy(id, &text, &[host, endpoint, host, cidr, endpoint]);
        assert!(matcher.has_match(&urls, Some(host)));
        assert!(!matcher.has_match(&urls, Some(cidr)));
    }
}

#[test]
fn builtin_ip_periods_keep_sentence_boundaries_without_rescuing_malformed_suffixes() {
    for (id, text, expected) in [
        (
            "ipv4",
            "宛先 192.0.2.1. dst (192.0.2.1:443.) CIDR 192[.]0[.]2[.]0/24.",
            ["192.0.2.1", "192.0.2.1:443", "192[.]0[.]2[.]0/24"],
        ),
        (
            "ipv6",
            "宛先 2001:db8::1. dst ([fe80::1%eth0]:443.) CIDR 2001:db8::/32.",
            ["2001:db8::1", "[fe80::1%eth0]:443", "2001:db8::/32"],
        ),
    ] {
        let matcher = check(builtin(id), text, &expected);
        for hit in matcher.occurrences(text) {
            assert_eq!(&text[hit.end..hit.end + 1], ".");
            for suffix in [".9", "..", "./24", ".:80", ".local", ".[.]5"] {
                let malformed = format!("value={}{suffix}", hit.value);
                assert!(!matcher.has_match(&malformed, None), "{malformed}");
            }
        }
    }
}

#[test]
fn builtin_paths_preserve_whitespace_inside_matching_quotes() {
    let cases = [
        (
            "windows-path",
            r#"Opened "C:\Program Files\Vendor\Logs" and 'D:\Case Files\archive' and C:\Temp\logs."#,
            [
                r"C:\Program Files\Vendor\Logs",
                r"D:\Case Files\archive",
                r"C:\Temp\logs.",
            ],
            r"C:\Program",
        ),
        (
            "unc-path",
            r#"Copied "\\fileserver\shared reports\archive" and '\\other\share\case notes' and \\host\share\report.txt"#,
            [
                r"\\fileserver\shared reports\archive",
                r"\\other\share\case notes",
                r"\\host\share\report.txt",
            ],
            r"\\fileserver\shared",
        ),
        (
            "posix-path",
            r#"Wrote "/home/alice/case notes/report.txt" and '/var/log/調査 notes' and /tmp/log"#,
            [
                "/home/alice/case notes/report.txt",
                "/var/log/調査 notes",
                "/tmp/log",
            ],
            "/home/alice/case",
        ),
    ];
    for (id, text, expected, truncated) in cases {
        let matcher = check(builtin(id), text, &expected);
        assert!(!matcher.has_match(text, Some(truncated)));
    }
}

#[test]
fn builtin_path_quotes_do_not_join_unterminated_or_non_path_values() {
    let matcher = CompiledFormat::new(builtin("posix-path")).unwrap();
    let text = "\"/tmp/first partial'\nsecond text\"";
    assert!(!matcher.has_match(text, Some("/tmp/first partial")));
    assert!(!matcher.has_match(text, Some("/tmp/first partial'\nsecond text")));
    for invalid in [
        r#""https://example.org/a b""#,
        r#""relative/a b""#,
        r#""/""#,
    ] {
        assert!(!matcher.has_match(invalid, None), "{invalid}");
    }
}

#[test]
fn builtin_mac_matches_colon_delimited_labels_without_salvaging_long_addresses() {
    let text = "srcmac:00:1A:2b:3C:4d:5E,dst=AA-BB-CC-DD-EE-FF 抽出:001a.2b3c.4d5e";
    let matcher = check(
        builtin("mac"),
        text,
        &["00:1A:2b:3C:4d:5E", "AA-BB-CC-DD-EE-FF", "001a.2b3c.4d5e"],
    );
    for invalid in [
        "00:11:22:33:44:55:66",
        "srcmac:00:11:22:33:44:55:66",
        "srcmac:00:11-22:33:44:55",
        "12345:00:11:22:33:44:55",
        "00-11-22-33-44-55:AA:BB:CC:DD:EE:FF",
        "srcmac::00:11:22:33:44:55",
    ] {
        assert!(!matcher.has_match(invalid, None), "{invalid}");
    }
}

#[test]
fn absent_and_zero_length_captures_do_not_count_or_skip_the_next_value() {
    let optional = CompiledFormat::new(&definition(r"a|(?P<value>b)", Some("value"))).unwrap();
    assert_eq!(
        optional
            .occurrences("abb")
            .map(|value| value.value)
            .collect::<Vec<_>>(),
        ["b", "b"]
    );
    let empty = CompiledFormat::new(&definition(r"(?P<value>\b)", Some("value"))).unwrap();
    assert_eq!(empty.occurrences("日本 abc").count(), 0);
    assert!(!empty.has_match("日本 abc", None));
    let mixed = CompiledFormat::new(&definition(r"(?P<value>a*)", Some("value"))).unwrap();
    assert_eq!(
        mixed
            .occurrences("日本abbaa")
            .map(|value| value.value)
            .collect::<Vec<_>>(),
        ["a", "aa"]
    );
}

#[test]
fn checked_traversal_can_cancel_inside_one_cell_without_any_returned_match() {
    use crate::error::AppError;

    for (pattern, validation, equals, text) in [
        (
            "(?P<value>x)",
            Some(FormatValidation::Ipv4Like),
            None,
            "x".repeat(4096),
        ),
        ("x|(?P<value>z)", None, None, "x".repeat(4096)),
        ("(?P<value>)", None, None, "日本".repeat(2048)),
        ("(?P<value>x)", None, Some("not-x"), "x".repeat(4096)),
    ] {
        let mut definition = definition(pattern, Some("value"));
        definition.validation = validation;
        let matcher = CompiledFormat::new(&definition).unwrap();
        let mut checks = 0;
        let error = matcher
            .has_match_with_check(&text, equals, &mut || {
                checks += 1;
                if checks == 2 {
                    Err(AppError::Message("Cancelled.".into()))
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "Cancelled.", "{pattern}");
        assert_eq!(
            checks, 2,
            "a rejected/empty capture must still reach checkpoints"
        );
    }
}

#[test]
fn checked_traversal_preserves_unchecked_values_and_utf8_offsets() {
    let matcher = CompiledFormat::new(&definition(
        r"(?:\A|[ ,])(?P<value>[A-Z]+)(?:[ ,]|\z)",
        Some("value"),
    ))
    .unwrap();
    let text = "日本 AA,BB,AA 日本";
    let expected = matcher.occurrences(text).collect::<Vec<_>>();
    let mut checked = matcher.occurrences(text);
    let mut actual = Vec::new();
    while let Some(value) = checked.next_with_check(&mut || Ok(())).unwrap() {
        actual.push(value);
    }
    assert_eq!(actual, expected);
}

#[test]
fn anchors_keep_full_cell_meaning_after_each_occurrence() {
    let anchored = CompiledFormat::new(&definition(r"\A(?P<value>[A-Z])", Some("value"))).unwrap();
    assert_eq!(
        anchored
            .occurrences("ABC")
            .map(|value| value.value)
            .collect::<Vec<_>>(),
        ["A"]
    );
    let whole = CompiledFormat::new(&definition(r"\A[A-Z]+\z", None)).unwrap();
    assert_eq!(whole.occurrences("ABC").next().unwrap().value, "ABC");
    assert!(!whole.has_match("ABC DEF", None));
}

#[test]
fn invalid_definitions_and_examples_are_rejected_before_use() {
    assert!(CompiledFormat::new(&definition(r"(?<=x)y", None)).is_err());
    assert!(CompiledFormat::new(&definition("x", Some("missing"))).is_err());
    let mut invalid = definition("x", None);
    invalid.examples = Some(vec![FormatExample {
        text: "x".into(),
        values: vec!["y".into()],
    }]);
    assert!(CompiledFormat::new(&invalid)
        .unwrap_err()
        .to_string()
        .contains("example 1"));
}

#[test]
fn builtin_ipv4_preserves_all_addresses_and_rejects_invalid_boundaries() {
    let ipv4 = check(
        builtin("ipv4"),
        "src:10.0.0.1,8.8.8.8:443",
        &["10.0.0.1", "8.8.8.8:443"],
    );
    assert!(!ipv4.has_match("256.1.2.3 1.2.3.4.5 001.2.3.4", None));
    for address in [
        "10.1.2.3",
        "172.31.255.255",
        "172.32.0.1",
        "127.0.0.1",
        "100.64.0.1",
        "169.254.1.1",
        "192.0.2.1",
        "198.18.0.1",
        "224.0.0.1",
        "240.0.0.1",
        "192.0.0.9",
        "192.0.0.8",
    ] {
        assert_eq!(ipv4.occurrences(address).next().unwrap().value, address);
    }
}
