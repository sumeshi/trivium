use super::{assert_obsolete_pattern, CompiledFormat, FormatDefinition};

#[test]
fn current_builtin_url_keeps_path_punctuation_and_prior_snapshots_are_rejected() {
    let current: FormatDefinition =
        serde_json::from_str(include_str!("../../../../../definitions/formats/url.json")).unwrap();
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
    let matcher = CompiledFormat::new(&current).unwrap();
    let found: Vec<_> = matcher.occurrences(text).collect();
    assert_eq!(
        found.iter().map(|found| found.value).collect::<Vec<_>>(),
        expected
    );
    for value in found {
        assert_eq!(&text[value.start..value.end], value.value);
    }
    older.id = "saved-url-copy".into();
    for format in [previous, pre_path, earlier, older] {
        assert_obsolete_pattern(&format);
    }
}
