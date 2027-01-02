use super::{builtin, check, check_copy, CompiledFormat};

#[test]
fn arrows_separate_values_without_splitting_hyphens_or_angle_wrapped_fields() {
    for (id, a, b) in [
        ("ipv4", "192.0.2.10:3333", "192.0.2.20:80"),
        ("ipv6", "fe80::1%eth-0", "fe80::2%eth-1"),
        ("mac", "02-00-00-00-00-01", "02-00-00-00-00-02"),
        ("domain", "foo-bar.example.org", "test.example.org"),
        ("email", "first-last@example.org", "other@example.org"),
        ("url", "https://a.example/one-two", "https://b.example/"),
        ("windows-sid", "S-1-5-18", "S-1-5-32-544"),
        (
            "uuid",
            "123e4567-e89b-12d3-a456-426614174000",
            "123e4567-e89b-12d3-a456-426614174001",
        ),
        (
            "registry-path",
            r"HKCU\Software\Case Notes",
            r"HKLM\Software\Example",
        ),
    ] {
        check_copy(id, &format!("接続 {a}->{b}<-{a}<->{b}"), &[a, b, a, b]);
    }
    check_copy(
        "registry-path",
        r"<HKCU\Software\Case Notes-> HKCU\Software\One -> HKLM\Software\Two",
        &[
            r"HKCU\Software\Case Notes-",
            r"HKCU\Software\One",
            r"HKLM\Software\Two",
        ],
    );
    check_copy(
        "ipv4",
        r#"<msg data="192.0.2.1->192.0.2.2->192.0.2.5"/> latency<10 192.0.2.3<-192.0.2.4 latency>10"#,
        &[
            "192.0.2.1",
            "192.0.2.2",
            "192.0.2.5",
            "192.0.2.3",
            "192.0.2.4",
        ],
    );
    let encoded = "U2FtcGxlIGVuY29kZWQgZm9yZW5zaWMgdGV4dCBjb250ZW50Lg==";
    check_copy("base64", &format!("<payload: {encoded}>end"), &[encoded]);
    let mut custom = super::definition(r"(?P<value>a->b)", Some("value"));
    custom.id = "url".into();
    assert!(CompiledFormat::new(&custom)
        .unwrap()
        .has_match("a->b", Some("a->b")));
}

#[test]
fn builtin_email_quotes_keep_inner_punctuation_and_exact_offsets() {
    let text = concat!(
        "宛先 user='o'connor=work@example.org','alice@example.org' 'unpaired@example.org ",
        "src ='first@example.org',fields[src]='a=b@example.org'|user='second@example.org' [user='new@example.org'] {dst='log@example.org'} ",
        "foo+tag='last@example.org' team=alice@example.org ",
        "Name<-foo@example.org> abc/def@example.org ",
        "https://example.net/login?user=alice@example.org&to=a=b@example.org&role=staff ",
        "https://example.net/people/one+two@example.org https://example.net/?to=a/b@example.org ",
        "https://example.net/?next=https://a.example/u/bob@example.org&to=second@example.org",
    );
    let matcher = check_copy(
        "email",
        text,
        &[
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
            "-foo@example.org",
            "abc/def@example.org",
            "alice@example.org",
            "a=b@example.org",
            "one+two@example.org",
            "a/b@example.org",
            "bob@example.org",
            "second@example.org",
        ],
    );
    assert!(!matcher.has_match(text, Some("user='o'connor=work@example.org")));
    assert!(!matcher.has_match("user='@example.org'", None));
}

#[test]
fn builtin_urls_keep_nested_components_and_return_unmodified_evidence() {
    let text = concat!(
        "src:https://a.example,dst:https://b.example ",
        "src:https://a.example/path,dst:hxxps[:]//b[.]example/path ",
        "https://a.example/path|200|461 https://a.example|404|- ",
        "GET|https://a.example/path?q=x|200|461|0.61 https://a.example/path?q=x|200|461 ",
        "<url: https://example.org/a-> link<https://example.org/?key=>, ",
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
        "https://a.example",
        "https://b.example",
        "https://a.example/path",
        "hxxps[:]//b[.]example/path",
        "https://a.example/path",
        "https://a.example",
        "https://a.example/path?q=x",
        "https://a.example/path?q=x|200|461",
        "https://example.org/a-",
        "https://example.org/?key=",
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
    let matcher = check_copy("url", text, &expected);
    assert!(!matcher.has_match(text, Some("https://example.org/wiki/Topic_")));
    assert!(!matcher.has_match(text, Some("https://nested.example.org/path")));
}

#[test]
fn a_url_inside_an_unmatched_scheme_keeps_its_original_closing_boundary() {
    let text = "prefixhttps://example.org/a/(alpha(https://inner.example.org/page)) https://other.example.org/topic_(a_(b))";
    let matcher = check(
        builtin("url"),
        text,
        &[
            "https://inner.example.org/page",
            "https://other.example.org/topic_(a_(b))",
        ],
    );
    assert!(!matcher.has_match(text, Some("https://inner.example.org/page)")));
}

#[test]
fn path_fields_split_only_unquoted_assignments_to_another_path() {
    check_copy(
        "registry-path",
        r#"src=HKCU\Software\Case Notes, dst=HKLM\Software\System;fields[copy]:'HKU\A, dst=HKLM\B'|HKCU\A,B;flag=a=b"#,
        &[
            r"HKCU\Software\Case Notes",
            r"HKLM\Software\System",
            r"HKU\A, dst=HKLM\B",
            r"HKCU\A,B;flag=a=b",
        ],
    );
    check_copy(
        "posix-path",
        r#"cwd='/' src=/tmp/a,dst=/etc/passwd、退避:/var/log/二;next="/tmp/a,dst=/tmp/b" /tmp/a,b;tag=x note='end'"#,
        &[
            "/tmp/a",
            "/etc/passwd",
            "/var/log/二",
            "/tmp/a,dst=/tmp/b",
            "/tmp/a,b;tag=x",
        ],
    );
    check_copy(
        "windows-path",
        r#"src=C:\Temp\a,b;v=1,env=HKEY_FAKE\notes.txt,dst="C:\,Temp\O'Brien; dst=HKLM\Other""#,
        &[
            r"C:\Temp\a,b;v=1,env=HKEY_FAKE\notes.txt",
            r"C:\,Temp\O'Brien; dst=HKLM\Other",
        ],
    );
}

#[test]
fn path_lists_keep_internal_punctuation_and_exact_spans() {
    check_copy(
        "posix-path",
        r#"日本 /var/log/auth.log,/var/log/audit.log;/tmp/一, /tmp/二 (/tmp/a(1)) [/tmp/a,b] /tmp/a;b "/tmp/a,/tmp/b" '/tmp/x,' "#,
        &[
            "/var/log/auth.log",
            "/var/log/audit.log",
            "/tmp/一",
            "/tmp/二",
            "/tmp/a(1)",
            "/tmp/a,b",
            "/tmp/a;b",
            "/tmp/a,/tmp/b",
            "/tmp/x,",
        ],
    );
    check_copy(
        "posix-path",
        r#"(/a,/b,/c) (/tmp/test(2)), /tmp/x(y) "/tmp/a,/tmp/b" "#,
        &[
            "/a",
            "/b",
            "/c",
            "/tmp/test(2)",
            "/tmp/x(y)",
            "/tmp/a,/tmp/b",
        ],
    );
    check_copy(
        "windows-path",
        r#"Opened (C:\Temp\data) C:\Temp\data, file=note.txt C:\Temp\a,b.txt "C:\Temp\a, file=note.txt""#,
        &[
            r"C:\Temp\data",
            r"C:\Temp\data",
            r"C:\Temp\a,b.txt",
            r"C:\Temp\a, file=note.txt",
        ],
    );
    check_copy(
        "unc-path",
        r#"[\\host\share\dir] \\host\share\data; file=note.txt "\\host\share\dir)""#,
        &[
            r"\\host\share\dir",
            r"\\host\share\data",
            r"\\host\share\dir)",
        ],
    );
}

#[test]
fn url_paths_keep_punctuation() {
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
    check(builtin("url"), text, &expected);
}
