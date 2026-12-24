use super::*;
use std::path::PathBuf;
use uuid::Uuid;

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("trivium-theme-test-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn profiles(directory: &Path) -> usize {
    fs::read_dir(directory)
        .unwrap()
        .filter(|entry| entry.as_ref().unwrap().file_name() != ".trivium.lock")
        .count()
}

fn profile(id: &str) -> String {
    format!("{{\"type\":\"trivium-theme\",\"version\":1,\"id\":\"{id}\",\"name\":\"紫\",\"base\":\"dark\",\"colors\":{{\"accent\":\"#aBc\"}}}}")
}

#[test]
fn profiles_keep_json_bytes_and_replace_only_the_managed_id() {
    let directory = Directory::new();
    let themes = directory.0.join("themes");
    let source = format!("  {}\n", profile("9-investigation"));
    save_profile(&themes, "9-investigation", &source, None).unwrap();
    let destination = themes.join("9-investigation.json");
    assert_eq!(fs::read_to_string(&destination).unwrap(), source);
    let replacement = source.replace("#aBc", "#112233");
    save_profile(&themes, "9-investigation", &replacement, Some(&source)).unwrap();
    for stale in [None, Some(source.as_str())] {
        assert!(matches!(
            save_profile(&themes, "9-investigation", &source, stale),
            Err(AppError::CatalogRejected(_))
        ));
    }
    assert_eq!(fs::read_to_string(destination).unwrap(), replacement);
    assert_eq!(profiles(&themes), 1);
}

#[test]
fn invalid_ids_documents_and_oversized_json_never_change_existing_profiles() {
    let directory = Directory::new();
    let original = profile("saved");
    save_profile(&directory.0, "saved", &original, None).unwrap();
    let overlong = "a".repeat(65);
    for id in [
        "",
        "../saved",
        "a/b",
        "a\\b",
        "UPPER",
        "_hidden",
        "con",
        "com1",
        "lpt9",
        "__proto__",
        "constructor",
        "prototype",
        overlong.as_str(),
    ] {
        assert!(
            save_profile(&directory.0, id, &profile(id), None).is_err(),
            "{id}"
        );
    }
    let boundary = "a".repeat(64);
    save_profile(&directory.0, &boundary, &profile(&boundary), None).unwrap();
    fs::remove_file(directory.0.join(format!("{boundary}.json"))).unwrap();
    for text in [
        "null".to_owned(),
        "{}".to_owned(),
        profile("other"),
        profile("saved").replace("\"version\":1", "\"version\":2"),
        format!("{}{}", profile("saved"), " ".repeat(MAX_THEME_BYTES)),
    ] {
        assert!(save_profile(&directory.0, "saved", &text, None).is_err());
        assert_eq!(
            fs::read_to_string(directory.0.join("saved.json")).unwrap(),
            original
        );
    }
    assert_eq!(profiles(&directory.0), 1);
}

#[test]
fn theme_size_limit_counts_utf8_bytes_at_the_exact_boundary() {
    let directory = Directory::new();
    let base = profile("boundary-theme").replace(
        "\"name\":\"紫\"",
        &format!("\"name\":\"{}\"", "紫".repeat(20)),
    );
    let padding = MAX_THEME_BYTES - base.len();
    let mut text = base;
    text.push_str(&" ".repeat(padding));
    assert_eq!(text.len(), MAX_THEME_BYTES);
    assert!(text.chars().count() < MAX_THEME_BYTES);
    save_profile(&directory.0, "boundary-theme", &text, None).unwrap();
    let stored = fs::read(directory.0.join("boundary-theme.json")).unwrap();
    let oversized = format!("{text} ");
    let error = save_profile(&directory.0, "boundary-theme", &oversized, Some(&text)).unwrap_err();
    assert!(error.to_string().contains("64 KiB"), "{error}");
    assert_eq!(
        fs::read(directory.0.join("boundary-theme.json")).unwrap(),
        stored
    );
}

#[test]
fn catalog_limit_allows_replacement_but_not_another_profile() {
    let directory = Directory::new();
    for index in 0..MAX_USER_THEMES {
        let id = format!("theme-{index}");
        save_profile(&directory.0, &id, &profile(&id), None).unwrap();
    }
    assert!(save_profile(&directory.0, "overflow", &profile("overflow"), None).is_err());
    assert!(!directory.0.join("overflow.json").exists());
    save_profile(
        &directory.0,
        "theme-0",
        &profile("theme-0").replace("#aBc", "#abc123"),
        Some(&profile("theme-0")),
    )
    .unwrap();
    assert_eq!(profiles(&directory.0), MAX_USER_THEMES);
}

#[test]
fn a_directory_cannot_be_replaced_by_a_theme() {
    let directory = Directory::new();
    fs::create_dir(directory.0.join("saved.json")).unwrap();
    assert!(save_profile(&directory.0, "saved", &profile("saved"), None).is_err());
    assert!(directory.0.join("saved.json").is_dir());
}

#[cfg(unix)]
#[test]
fn theme_symlinks_and_redirected_catalogs_cannot_overwrite_external_files() {
    use std::os::unix::fs::symlink;
    let directory = Directory::new();
    let themes = directory.0.join("themes");
    fs::create_dir(&themes).unwrap();
    let external = directory.0.join("external.json");
    fs::write(&external, "private original").unwrap();
    symlink(&external, themes.join("saved.json")).unwrap();
    assert!(save_profile(&themes, "saved", &profile("saved"), None).is_err());
    let linked = directory.0.join("linked");
    symlink(&themes, &linked).unwrap();
    assert!(save_profile(&linked, "other", &profile("other"), None).is_err());
    assert_eq!(fs::read_to_string(external).unwrap(), "private original");
    assert!(!themes.join("other.json").exists());
}

#[cfg(unix)]
#[test]
fn created_theme_directories_and_profiles_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let directory = Directory::new();
    let themes = directory.0.join("themes");
    save_profile(&themes, "saved", &profile("saved"), None).unwrap();
    assert_eq!(
        fs::metadata(&themes).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(themes.join("saved.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(themes.join(".trivium.lock"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

#[test]
fn theme_schema_validation_matches_the_frontend_contract() {
    let valid = profile("schema-check");
    validate_profile("schema-check", &valid).unwrap();
    let name_64 = format!("\"name\":\"{}\"", "😀".repeat(32));
    validate_profile("schema-check", &valid.replace("\"name\":\"紫\"", &name_64)).unwrap();
    let all_colors = "{\"bg\":\"#ABC\",\"fg\":\"#aabbcc\",\"muted\":\"#ABC\",\"surface\":\"#aabbcc\",\"surface-weak\":\"#ABC\",\"surface-soft\":\"#aabbcc\",\"surface-strong\":\"#ABC\",\"border\":\"#aabbcc\",\"border-strong\":\"#ABC\",\"accent\":\"#aabbcc\",\"accent-contrast\":\"#ABC\",\"accent-border\":\"#aabbcc\"}";
    validate_profile(
        "schema-check",
        &valid.replace("{\"accent\":\"#aBc\"}", all_colors),
    )
    .unwrap();
    for base in BUILTIN_THEME_IDS {
        validate_profile(
            "schema-check",
            &valid.replace("\"base\":\"dark\"", &format!("\"base\":\"{base}\"")),
        )
        .unwrap();
    }

    let name_65 = format!("\"name\":\"{}\"", "a".repeat(65));
    let emoji_over = format!("\"name\":\"{}\"", "😀".repeat(33));
    let invalid = [
        "null".to_owned(),
        "[]".to_owned(),
        valid.replace("\"name\":\"紫\"", "\"name\":\"   \""),
        valid.replace("\"name\":\"紫\"", &name_65),
        valid.replace("\"name\":\"紫\"", &emoji_over),
        valid.replace("\"name\":\"紫\",", ""),
        valid.replace("\"name\":\"紫\"", "\"name\":7"),
        valid.replace("\"base\":\"dark\"", "\"base\":\"missing\""),
        valid.replace("\"base\":\"dark\"", "\"base\":\"user:dark\""),
        valid.replace("\"base\":\"dark\",", ""),
        valid.replace(
            "\"colors\":{\"accent\":\"#aBc\"}",
            "\"colors\":{\"positive\":\"#abc\"}",
        ),
        valid.replace(
            "\"colors\":{\"accent\":\"#aBc\"}",
            "\"colors\":{\"accent\":\"#12345678\"}",
        ),
        valid.replace(
            "\"colors\":{\"accent\":\"#aBc\"}",
            "\"colors\":{\"accent\":\"transparent\"}",
        ),
        valid.replace(
            "\"colors\":{\"accent\":\"#aBc\"}",
            "\"colors\":{\"accent\":\"#ggg\"}",
        ),
        valid.replace("\"colors\":{\"accent\":\"#aBc\"}", "\"colors\":[]"),
        valid.replace("\"colors\":{\"accent\":\"#aBc\"}", "\"colors\":null"),
        valid.replace(",\"colors\":{\"accent\":\"#aBc\"}", ""),
        valid.replace("\"version\":1", "\"version\":1.5"),
        valid.replace("\"version\":1", "\"version\":1,\"extra\":true"),
        valid.replace("\"type\":\"trivium-theme\"", "\"type\":\"trivium-view\""),
        valid.replace("\"id\":\"schema-check\"", "\"id\":\"another-id\""),
        valid.replace("\"base\":\"dark\"", "\"base\":\"dark\",\"unknown\":true"),
    ];
    for text in invalid {
        let error = validate_profile("schema-check", &text).unwrap_err();
        assert!(
            matches!(error, AppError::CatalogRejected(_)),
            "{text}: {error}"
        );
    }
    let overlong_id = "a".repeat(65);
    for id in ["A", "aB", "_hidden", overlong_id.as_str()] {
        let error = validate_profile(id, &profile(id)).unwrap_err();
        assert!(
            matches!(error, AppError::CatalogRejected(_)),
            "{id}: {error}"
        );
    }
    validate_profile("9-theme", &profile("9-theme")).unwrap();
}

#[test]
fn invalid_schema_keeps_existing_profiles_unchanged() {
    let directory = Directory::new();
    let original = profile("keep-schema");
    save_profile(&directory.0, "keep-schema", &original, None).unwrap();
    for text in [
        original.replace("\"base\":\"dark\"", "\"base\":\"missing\""),
        original.replace(
            "\"colors\":{\"accent\":\"#aBc\"}",
            "\"colors\":{\"surface\":\"red\"}",
        ),
        original.replace("\"name\":\"紫\"", "\"name\":\"\""),
        original.replace("\"id\":\"keep-schema\"", "\"id\":\"other-id\""),
    ] {
        let error = save_profile(&directory.0, "keep-schema", &text, Some(&original)).unwrap_err();
        assert!(matches!(error, AppError::CatalogRejected(_)), "{error}");
        assert_eq!(
            fs::read_to_string(directory.0.join("keep-schema.json")).unwrap(),
            original
        );
    }
}
