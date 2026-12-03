use serde_json::json;

use super::*;

fn definition(pattern: &str, capture: Option<&str>) -> FormatDefinition {
    serde_json::from_value(json!({"schemaVersion":1,"id":"test-pattern","name":"Test",
        "pattern":pattern,"valueGroup":capture}))
    .unwrap()
}

fn ip_pattern_before_sentence_periods(definition: &FormatDefinition) -> String {
    definition
        .pattern
        .replace(r#"|\.(?:\z|[\s"')\]}>;,!?])"#, "")
        .replace(
            r"|[0-9A-Fa-f]{0,4}:(?:[0-9A-Fa-f:.]*[0-9A-Fa-f:])?",
            r"|[0-9A-Fa-f]{0,4}:[0-9A-Fa-f:.]*",
        )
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

#[test]
fn saved_builtin_url_snapshots_keep_path_punctuation_and_adjacent_addresses() {
    let current: FormatDefinition =
        serde_json::from_str(include_str!("../../../../definitions/formats/url.json")).unwrap();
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

    let text = concat!(
        "URLs: https://example.org/records;view=full;hxxps[:]//other[.]example/red,blue.csv ",
        "https://例え.テスト/(O'Reilly,https://inside.example/a) ",
        "https://example.org/owners'/reports 'https://example.org/owners' /reports ",
        "https://example.org/open?next=/owners'/reports,https://example.org/manual#sections'/links ",
        "'https://example.org/open?next=/owners' /reports",
    );
    let expected = [
        "https://example.org/records;view=full",
        "hxxps[:]//other[.]example/red,blue.csv",
        "https://例え.テスト/(O'Reilly,https://inside.example/a)",
        "https://example.org/owners'/reports",
        "https://example.org/owners",
        "https://example.org/open?next=/owners'/reports",
        "https://example.org/manual#sections'/links",
        "https://example.org/open?next=/owners",
    ];
    for format in [current, previous, pre_path, earlier, older] {
        let matcher = CompiledFormat::new(&format).unwrap();
        let found: Vec<_> = matcher.occurrences(text).collect();
        assert_eq!(
            found.iter().map(|found| found.value).collect::<Vec<_>>(),
            expected
        );
        for value in found {
            assert_eq!(&text[value.start..value.end], value.value);
        }
    }
}

#[test]
fn builtin_urls_keep_nested_components_and_return_unmodified_evidence() {
    let definition =
        serde_json::from_str(include_str!("../../../../definitions/formats/url.json")).unwrap();
    let matcher = CompiledFormat::new(&definition).unwrap();
    let text = concat!(
        "日本 (https://example.org/wiki/Topic_(α_(β_(γ))));https://example.org/search?f=(term_(value)) ",
        "https://example.org/doc#part_(a_(b)) ",
        "https://example.org/list/(outer,(inner,https://nested.example.org/path)),https://next.example.org/ok ",
        "https://example.org/incomplete_(outer_(inner) https://last.example.org/ok",
    );
    let expected = [
        "https://example.org/wiki/Topic_(α_(β_(γ)))",
        "https://example.org/search?f=(term_(value))",
        "https://example.org/doc#part_(a_(b))",
        "https://example.org/list/(outer,(inner,https://nested.example.org/path))",
        "https://next.example.org/ok",
        "https://example.org/incomplete_",
        "https://last.example.org/ok",
    ];
    let found = matcher.occurrences(text).collect::<Vec<_>>();
    assert_eq!(
        found.iter().map(|hit| hit.value).collect::<Vec<_>>(),
        expected
    );
    for hit in found {
        assert_eq!(&text[hit.start..hit.end], hit.value);
        assert!(matcher
            .has_match_with_check(text, Some(hit.value), &mut || Ok(()))
            .unwrap());
    }
    assert!(!matcher.has_match(text, Some("https://example.org/wiki/Topic_")));
    assert!(!matcher.has_match(text, Some("https://nested.example.org/path")));
}

#[test]
fn a_url_inside_an_unmatched_scheme_keeps_its_original_closing_boundary() {
    let definition =
        serde_json::from_str(include_str!("../../../../definitions/formats/url.json")).unwrap();
    let matcher = CompiledFormat::new(&definition).unwrap();
    let text = "prefixhttps://example.org/a/(alpha(https://inner.example.org/page)) https://other.example.org/topic_(a_(b))";
    let found = matcher
        .occurrences(text)
        .map(|hit| hit.value)
        .collect::<Vec<_>>();
    assert_eq!(
        found,
        [
            "https://inner.example.org/page",
            "https://other.example.org/topic_(a_(b))"
        ]
    );
    assert!(!matcher.has_match(text, Some("https://inner.example.org/page)")));
}

#[test]
fn builtin_ipv6_matches_colon_delimited_brackets_without_accepting_bare_suffixes() {
    let current: FormatDefinition =
        serde_json::from_str(include_str!("../../../../definitions/formats/ipv6.json")).unwrap();
    let mut previous = current.clone();
    previous.pattern = ip_pattern_before_sentence_periods(&current).replacen(
        r"[^\p{L}\p{N}_.%/\[\]]",
        r"[^\p{L}\p{N}_:.%/\[\]]",
        1,
    );
    previous.examples = None;
    for definition in [current, previous] {
        let matcher = CompiledFormat::new(&definition).unwrap();
        let text = "destination:[2001:db8::1]:443, dest:[::] plain=::1 invalid=12345::1";
        assert_eq!(
            matcher
                .occurrences(text)
                .map(|found| found.value)
                .collect::<Vec<_>>(),
            ["[2001:db8::1]:443", "[::]", "::1"],
        );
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
    }
    let mut custom = definition(r":(?P<value>2001:db8::1)", Some("value"));
    custom.id = "ipv6".into();
    custom.validation = Some(FormatValidation::Ipv6Like);
    let matcher = CompiledFormat::new(&custom).unwrap();
    assert!(matcher.has_match("dst:2001:db8::1", Some("2001:db8::1")));
}

#[test]
fn builtin_ip_periods_keep_sentence_boundaries_without_rescuing_malformed_suffixes() {
    for (source, text, expected) in [
        (
            include_str!("../../../../definitions/formats/ipv4.json"),
            "宛先 192.0.2.1. dst (192.0.2.1:443.) CIDR 192[.]0[.]2[.]0/24.",
            ["192.0.2.1", "192.0.2.1:443", "192[.]0[.]2[.]0/24"],
        ),
        (
            include_str!("../../../../definitions/formats/ipv6.json"),
            "宛先 2001:db8::1. dst ([fe80::1%eth0]:443.) CIDR 2001:db8::/32.",
            ["2001:db8::1", "[fe80::1%eth0]:443", "2001:db8::/32"],
        ),
    ] {
        let current: FormatDefinition = serde_json::from_str(source).unwrap();
        let previous = FormatDefinition {
            pattern: ip_pattern_before_sentence_periods(&current),
            examples: None,
            ..current.clone()
        };
        for definition in [current, previous] {
            let matcher = CompiledFormat::new(&definition).unwrap();
            let found = matcher.occurrences(text).collect::<Vec<_>>();
            assert_eq!(
                found.iter().map(|hit| hit.value).collect::<Vec<_>>(),
                expected
            );
            for hit in found {
                assert_eq!(&text[hit.start..hit.end], hit.value);
                assert_eq!(&text[hit.end..hit.end + 1], ".");
                for suffix in [".9", "..", "./24", ".:80", ".local", ".[.]5"] {
                    let malformed = format!("value={}{suffix}", hit.value);
                    assert!(!matcher.has_match(&malformed, None), "{malformed}");
                }
            }
        }
    }
}

#[test]
fn builtin_paths_preserve_whitespace_inside_matching_quotes() {
    let cases = [
        (
            include_str!("../../../../definitions/formats/windows-path.json"),
            r#"Opened "C:\Program Files\Vendor\Logs" and 'D:\Case Files\archive' and C:\Temp\logs."#,
            [
                r"C:\Program Files\Vendor\Logs",
                r"D:\Case Files\archive",
                r"C:\Temp\logs.",
            ],
            r"C:\Program",
        ),
        (
            include_str!("../../../../definitions/formats/unc-path.json"),
            r#"Copied "\\fileserver\shared reports\archive" and '\\other\share\case notes' and \\host\share\report.txt"#,
            [
                r"\\fileserver\shared reports\archive",
                r"\\other\share\case notes",
                r"\\host\share\report.txt",
            ],
            r"\\fileserver\shared",
        ),
        (
            include_str!("../../../../definitions/formats/posix-path.json"),
            r#"Wrote "/home/alice/case notes/report.txt" and '/var/log/調査 notes' and /tmp/log"#,
            [
                "/home/alice/case notes/report.txt",
                "/var/log/調査 notes",
                "/tmp/log",
            ],
            "/home/alice/case",
        ),
    ];
    for (source, text, expected, truncated) in cases {
        let definition = serde_json::from_str(source).unwrap();
        let matcher = CompiledFormat::new(&definition).unwrap();
        let found = matcher.occurrences(text).collect::<Vec<_>>();
        assert_eq!(
            found.iter().map(|hit| hit.value).collect::<Vec<_>>(),
            expected,
        );
        for hit in found {
            assert_eq!(&text[hit.start..hit.end], hit.value);
            assert!(matcher
                .has_match_with_check(text, Some(hit.value), &mut || Ok(()))
                .unwrap());
        }
        assert!(!matcher.has_match(text, Some(truncated)));
    }
}

#[test]
fn builtin_path_quotes_do_not_join_unterminated_or_non_path_values() {
    let definition = serde_json::from_str(include_str!(
        "../../../../definitions/formats/posix-path.json"
    ))
    .unwrap();
    let matcher = CompiledFormat::new(&definition).unwrap();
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
    let current: FormatDefinition =
        serde_json::from_str(include_str!("../../../../definitions/formats/mac.json")).unwrap();
    let mut previous = current.clone();
    previous.pattern = previous
        .pattern
        .replacen(r"[^\p{L}\p{N}_.\-]", r"[^\p{L}\p{N}_.:\-]", 1);
    previous.examples = None;
    for definition in [current, previous] {
        let matcher = CompiledFormat::new(&definition).unwrap();
        let text = "srcmac:00:1A:2b:3C:4d:5E,dst=AA-BB-CC-DD-EE-FF 抽出:001a.2b3c.4d5e";
        assert_eq!(
            matcher
                .occurrences(text)
                .map(|hit| hit.value)
                .collect::<Vec<_>>(),
            ["00:1A:2b:3C:4d:5E", "AA-BB-CC-DD-EE-FF", "001a.2b3c.4d5e"],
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
    invalid.schema_version = 2;
    assert!(CompiledFormat::new(&invalid).is_err());
    invalid.schema_version = 1;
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
    let root = std::env::temp_dir().join(format!("trivium-format-test-{}", uuid::Uuid::new_v4()));
    let entries = list_formats(&root).unwrap();
    let ipv4 = CompiledFormat::new(
        &entries
            .iter()
            .find(|entry| entry.definition.id == "ipv4")
            .unwrap()
            .definition,
    )
    .unwrap();
    assert_eq!(
        ipv4.occurrences("src:10.0.0.1,8.8.8.8:443")
            .map(|value| value.value)
            .collect::<Vec<_>>(),
        ["10.0.0.1", "8.8.8.8:443"]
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
    let _ = std::fs::remove_dir_all(root);
}
