use super::CompiledFormat;

#[test]
fn builtin_email_quotes_keep_inner_punctuation_and_exact_offsets() {
    let definition = serde_json::from_str(include_str!(
        "../../../../../definitions/formats/email.json"
    ))
    .unwrap();
    let matcher = CompiledFormat::new(&definition).unwrap();
    let text = concat!(
        "宛先 user='o'connor=work@example.org','alice@example.org' 'unpaired@example.org ",
        "src ='first@example.org',fields[src]='a=b@example.org'|user='second@example.org' [user='new@example.org'] {dst='log@example.org'} ",
        "foo+tag='last@example.org' team=alice@example.org",
    );
    let found = matcher.occurrences(text).collect::<Vec<_>>();
    assert_eq!(
        found.iter().map(|hit| hit.value).collect::<Vec<_>>(),
        [
            "o'connor=work@example.org",
            "alice@example.org",
            "'unpaired@example.org",
            "first@example.org",
            "a=b@example.org",
            "second@example.org",
            "new@example.org",
            "log@example.org",
            "foo+tag='last@example.org",
            "team=alice@example.org",
        ]
    );
    for hit in found {
        assert_eq!(&text[hit.start..hit.end], hit.value);
        assert!(matcher.has_match(text, Some(hit.value)));
    }
    assert!(!matcher.has_match(text, Some("user='o'connor=work@example.org")));
    assert!(!matcher.has_match("user='@example.org'", None));
}

#[test]
fn builtin_urls_keep_nested_components_and_return_unmodified_evidence() {
    let definition =
        serde_json::from_str(include_str!("../../../../../definitions/formats/url.json")).unwrap();
    let matcher = CompiledFormat::new(&definition).unwrap();
    let text = concat!(
        "日本 (https://example.org/wiki/Topic_(α_(β_(γ))));https://example.org/search?f=(term_(value)) ",
        "https://example.org/doc#part_(a_(b)) ",
        "https://a.example|https://b.example ",
        "https://a.example/一、https://b.example/二，https://c.example/三。hxxps[:]//d[.]example/f；https://e.example/g ",
        "https://example.org/path、part?key=一，二 https://example.org/(a、https://other.example/b) ",
        "https://a.example/a|hxxps[:]//b[.]example/b ",
        "src=https://a.example/a,b?ids=1,2,dst=hxxps[:]//b[.]example/b ",
        "https://a.example/one,next=https://b.example/two ",
        "src=https://a.example,status=200,dst=https://b.example/path,status=200 ",
        "fields[src] = https://c.example/(page,key=value),fields[status] = 200 ",
        "url=https://d.example/a,b?ids=1,2| user=alice ",
        "[src=https://one.example,dst=https://two.example] ",
        "src='https://a.example/x,key=value',dst=https://b.example;status=200 ",
        "url=https://a.example/page;view=full;dst='https://c.example/path' ",
        "src=https://a.example/file;status = 200 ",
        "https://e.example/a,key=value 'https://f.example/a,key=value' ",
        "https://a.example/list/(first|https://b.example/b)?x=1|2 ",
        "https://example.org/list/(outer,(inner,https://nested.example.org/path)),https://next.example.org/ok ",
        "https://example.org/incomplete_(outer_(inner) https://last.example.org/ok",
    );
    let expected = [
        "https://example.org/wiki/Topic_(α_(β_(γ)))",
        "https://example.org/search?f=(term_(value))",
        "https://example.org/doc#part_(a_(b))",
        "https://a.example",
        "https://b.example",
        "https://a.example/一",
        "https://b.example/二",
        "https://c.example/三",
        "hxxps[:]//d[.]example/f",
        "https://e.example/g",
        "https://example.org/path、part?key=一，二",
        "https://example.org/(a、https://other.example/b)",
        "https://a.example/a",
        "hxxps[:]//b[.]example/b",
        "https://a.example/a,b?ids=1,2",
        "hxxps[:]//b[.]example/b",
        "https://a.example/one,next=https://b.example/two",
        "https://a.example",
        "https://b.example/path",
        "https://c.example/(page,key=value)",
        "https://d.example/a,b?ids=1,2",
        "https://one.example",
        "https://two.example",
        "https://a.example/x,key=value",
        "https://b.example",
        "https://a.example/page;view=full",
        "https://c.example/path",
        "https://a.example/file",
        "https://e.example/a,key=value",
        "https://f.example/a,key=value",
        "https://a.example/list/(first|https://b.example/b)?x=1|2",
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
        serde_json::from_str(include_str!("../../../../../definitions/formats/url.json")).unwrap();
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
