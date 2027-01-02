use super::*;
use serde_json::json;

fn custom(id: &str) -> FormatDefinition {
    serde_json::from_value(json!({
        "id": id, "name": "Synthetic marker", "pattern": "MARKER-[0-9]+",
        "examples": [{"text": "x MARKER-42 y", "values": ["MARKER-42"]}]
    }))
    .unwrap()
}

#[test]
fn embedded_definitions_are_available_without_any_user_directory() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let entries = list_formats(&directory).unwrap().entries;
    assert!(
        !directory.exists(),
        "a read must not create a settings directory"
    );
    assert!(entries
        .iter()
        .any(|entry| entry.definition.id == "ipv4" && entry.builtin));
    assert_eq!(entries.len(), BUILTIN_FORMAT_JSON.len());
    assert!(entries
        .iter()
        .any(|entry| entry.definition.id == "base64" && entry.builtin));
    for retired in [
        "hex",
        "bitlocker-recovery-key",
        "cve",
        "jwt",
        "pem",
        "ssh-public-key",
        "ipv4-cidr",
        "ipv6-cidr",
        "ip-port",
        "defanged-ipv4",
        "defanged-domain",
        "defanged-url",
    ] {
        assert!(
            !entries.iter().any(|entry| entry.definition.id == retired),
            "{retired}"
        );
    }
    assert!(!entries
        .iter()
        .any(|entry| entry.definition.id.starts_with("phone")));
    for entry in entries {
        CompiledFormat::new(&entry.definition).unwrap();
        let embedded = BUILTIN_FORMAT_JSON
            .iter()
            .find(|(id, _)| *id == entry.definition.id)
            .unwrap();
        let original: FormatDefinition = serde_json::from_str(embedded.1).unwrap();
        assert_eq!(
            entry.definition, original,
            "catalog snapshots retain the entire embedded definition"
        );
    }
}

#[test]
fn user_definitions_round_trip_update_and_delete_without_touching_builtins() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let before = list_formats(&directory).unwrap().entries;
    let definition = custom("review-marker");
    let saved = save_format(&directory, &definition, None).unwrap();
    assert!(!saved.builtin);
    let bytes = fs::read(directory.join("review-marker.json")).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["id"],
        "review-marker"
    );
    // A fresh catalog read is also the application-restart path.
    let reopened = list_formats(&directory).unwrap().entries;
    assert_eq!(reopened.len(), before.len() + 1);
    let saved = reopened
        .iter()
        .find(|entry| entry.definition.id == "review-marker")
        .unwrap();
    assert!(!saved.builtin);
    assert_eq!(saved.definition.pattern, "MARKER-[0-9]+");
    let mut updated = definition.clone();
    updated.name = "Revised marker".into();
    save_format(&directory, &updated, Some(&definition)).unwrap();
    assert_eq!(
        list_formats(&directory)
            .unwrap()
            .entries
            .last()
            .unwrap()
            .definition
            .name,
        "Revised marker"
    );
    assert!(matches!(
        delete_format(&directory, &definition),
        Err(AppError::CatalogRejected(_))
    ));
    assert!(matches!(
        save_format(&directory, &definition, None),
        Err(AppError::CatalogRejected(_))
    ));
    assert!(matches!(
        save_format(&directory, &definition, Some(&definition)),
        Err(AppError::CatalogRejected(_))
    ));
    assert_eq!(
        stored_definition(&directory.join("review-marker.json"))
            .unwrap()
            .as_ref(),
        Some(&updated)
    );
    delete_format(&directory, &updated).unwrap();
    assert!(matches!(
        save_format(&directory, &definition, Some(&updated)),
        Err(AppError::CatalogRejected(_))
    ));
    assert_eq!(
        list_formats(&directory).unwrap().entries.len(),
        before.len()
    );
    assert!(!directory.join("review-marker.json").exists());
    delete_format(&directory, &updated).unwrap();
}

#[test]
fn copies_keep_the_builtin_capture_semantics_after_saving_and_reading_back() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let builtins = list_formats(&directory).unwrap().entries;
    for (id, text, expected) in [
        (
            "mac",
            "srcmac:00:1A:2b:3C:4d:5E srcmac:00:11:22:33:44:55:66",
            vec!["00:1A:2b:3C:4d:5E"],
        ),
        (
            "url",
            "https://example.org/one?next=/owners'/reports;https://other.example.org/two",
            vec![
                "https://example.org/one?next=/owners'/reports",
                "https://other.example.org/two",
            ],
        ),
        (
            "windows-path",
            r#"Opened "C:\Program Files\Vendor\Logs""#,
            vec![r"C:\Program Files\Vendor\Logs"],
        ),
        (
            "unc-path",
            r#"Copied "\\fileserver\shared reports\archive""#,
            vec![r"\\fileserver\shared reports\archive"],
        ),
        (
            "posix-path",
            r#"Wrote "/home/alice/case notes/report.txt""#,
            vec!["/home/alice/case notes/report.txt"],
        ),
        (
            "ipv6",
            "dest:[2001:db8::1]:443. Invalid=2001:db8::[::1]",
            vec!["[2001:db8::1]:443"],
        ),
    ] {
        let original = &builtins
            .iter()
            .find(|entry| entry.definition.id == id)
            .unwrap()
            .definition;
        let mut copy = original.clone();
        copy.id = format!("review-{id}-copy");
        copy.name.push_str(" copy");
        assert!(!save_format(&directory, &copy, None).unwrap().builtin);
        let saved = list_formats(&directory)
            .unwrap()
            .entries
            .into_iter()
            .find(|entry| entry.definition.id == copy.id)
            .unwrap();
        assert!(!saved.builtin);
        assert_eq!(saved.definition, copy);
        let builtin_matcher = CompiledFormat::new(original).unwrap();
        let copy_matcher = CompiledFormat::new(&saved.definition).unwrap();
        let occurrences = copy_matcher.occurrences(text).collect::<Vec<_>>();
        assert!(
            occurrences
                .iter()
                .copied()
                .eq(builtin_matcher.occurrences(text)),
            "{id}"
        );
        assert_eq!(
            occurrences.iter().map(|hit| hit.value).collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn changing_a_copied_regex_uses_the_edited_definition() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let original = list_formats(&directory)
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| entry.definition.id == "windows-path")
        .unwrap()
        .definition;
    let mut edited = original.clone();
    edited.id = "edited-windows-path".into();
    edited.name.push_str(" copy");
    edited.pattern = format!("(?:{})", original.pattern);
    let matcher =
        CompiledFormat::new(&save_format(&directory, &edited, None).unwrap().definition).unwrap();
    assert_eq!(
        matcher
            .occurrences(r#"Opened "C:\Program Files\Vendor\Logs""#)
            .next()
            .unwrap()
            .value,
        r"C:\Program"
    );
}

#[test]
fn invalid_replacement_preserves_a_saved_user_definition() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let definition = custom("preserved");
    save_format(&directory, &definition, None).unwrap();
    let path = directory.join("preserved.json");
    let original = fs::read(&path).unwrap();
    let mut invalid = definition.clone();
    invalid.pattern = "(?=unsupported-lookahead)".into();
    assert!(matches!(
        save_format(&directory, &invalid, None),
        Err(AppError::CatalogRejected(_))
    ));
    assert_eq!(fs::read(&path).unwrap(), original);
}

#[test]
fn builtins_cannot_be_overridden_or_deleted_and_file_identity_is_checked() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let entries = list_formats(&directory).unwrap().entries;
    let builtin = entries
        .iter()
        .find(|entry| entry.definition.id == "ipv4")
        .unwrap();
    assert!(save_format(&directory, &builtin.definition, None).is_err());
    assert!(delete_format(&directory, &builtin.definition).is_err());
    assert!(!directory.exists());
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join("different.json"),
        serde_json::to_vec(&custom("actual")).unwrap(),
    )
    .unwrap();
    assert!(list_formats(&directory)
        .unwrap()
        .warnings
        .join(" ")
        .contains("file name"));
    fs::remove_file(directory.join("different.json")).unwrap();
    fs::write(
        directory.join("ipv4.json"),
        serde_json::to_vec(&builtin.definition).unwrap(),
    )
    .unwrap();
    assert!(list_formats(&directory)
        .unwrap()
        .warnings
        .join(" ")
        .contains("built-in"));
}

#[test]
fn invalid_and_nonportable_ids_cannot_escape_the_managed_directory() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    for id in [
        "",
        "../escape",
        "a/b",
        "a\\b",
        ".hidden",
        "Upper",
        "con",
        "com1",
        "lpt9",
        "trailing.",
    ] {
        assert!(validate_format_id(id).is_err(), "{id:?}");
        assert!(
            save_format(&directory, &custom(id), None).is_err(),
            "{id:?}"
        );
        assert!(delete_format(&directory, &custom(id)).is_err(), "{id:?}");
    }
    assert!(!directory.exists());
    assert!(validate_format_id("user_ipv4-2").is_ok());
}

#[test]
fn malformed_and_oversized_custom_files_are_reported_without_modifying_them() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path();
    let path = directory.join("broken.json");
    save_format(directory, &custom("healthy"), None).unwrap();
    fs::write(&path, b"{").unwrap();
    let catalog = list_formats(directory).unwrap();
    assert!(catalog.entries.iter().any(|entry| entry.builtin));
    assert!(catalog
        .entries
        .iter()
        .any(|entry| entry.definition.id == "healthy"));
    assert!(catalog.warnings[0].contains("broken.json"));
    assert!(catalog.warnings[0].contains("Invalid custom format JSON"));
    assert_eq!(fs::read(&path).unwrap(), b"{");
    fs::write(&path, format!(r#"{{"{}":0}}"#, "x".repeat(4096))).unwrap();
    let warning = &list_formats(directory).unwrap().warnings[0];
    assert!(warning.contains("unknown field") && warning.len() <= 240);
    fs::write(&path, vec![b' '; MAX_FORMAT_BYTES + 1]).unwrap();
    assert!(list_formats(directory)
        .unwrap()
        .warnings
        .join(" ")
        .contains("256 KiB"));
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        (MAX_FORMAT_BYTES + 1) as u64
    );
}

#[test]
fn custom_definition_size_limit_accepts_the_exact_boundary_and_rejects_larger_files() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path();
    let path = directory.join("boundary-limit.json");
    let mut bytes = serde_json::to_vec(&custom("boundary-limit")).unwrap();
    bytes.resize(MAX_FORMAT_BYTES, b' ');
    fs::write(&path, &bytes).unwrap();
    let entries = list_formats(directory).unwrap().entries;
    assert!(entries
        .iter()
        .any(|entry| entry.definition.id == "boundary-limit"));
    bytes.push(b' ');
    fs::write(&path, &bytes).unwrap();
    let error = list_formats(directory).unwrap().warnings.join(" ");
    assert!(error.to_string().contains("256 KiB"), "{error}");
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        (MAX_FORMAT_BYTES + 1) as u64
    );
}

#[cfg(unix)]
#[test]
fn managed_directory_and_definition_symlinks_are_rejected() {
    use std::os::unix::fs::symlink;
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path();
    let outside = directory.join("outside");
    fs::create_dir(&outside).unwrap();
    let root_link = directory.join("linked");
    symlink(&outside, &root_link).unwrap();
    assert!(matches!(
        save_format(&root_link, &custom("marker"), None),
        Err(AppError::Message(_))
    ));
    assert!(list_formats(&root_link).is_err());
    let root = directory.join("formats");
    fs::create_dir(&root).unwrap();
    save_format(&root, &custom("healthy"), None).unwrap();
    let original = outside.join("source.json");
    let bytes = serde_json::to_vec(&custom("marker")).unwrap();
    fs::write(&original, &bytes).unwrap();
    symlink(&original, root.join("marker.json")).unwrap();
    let catalog = list_formats(&root).unwrap();
    assert!(catalog.entries.iter().any(|entry| entry.builtin));
    assert!(catalog
        .entries
        .iter()
        .any(|entry| entry.definition.id == "healthy"));
    assert!(!catalog
        .entries
        .iter()
        .any(|entry| entry.definition.id == "marker"));
    let warnings = catalog.warnings.join(" ");
    assert!(warnings.contains("marker.json"), "{warnings}");
    assert!(warnings.contains("ordinary JSON files"), "{warnings}");
    assert!(save_format(&root, &custom("marker"), None).is_err());
    assert!(delete_format(&root, &custom("marker")).is_err());
    assert_eq!(fs::read(&original).unwrap(), bytes);
}

#[test]
fn nonregular_and_excess_entries_are_skipped_with_warnings() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    for index in (0..MAX_SKIPPED_DETAILS + 3).rev() {
        fs::create_dir(root.join(format!("bad-{index:03}.json"))).unwrap();
    }
    let ids: Vec<_> = (0..MAX_CUSTOM_FORMATS)
        .map(|i| format!("custom-{i:03}"))
        .collect();
    for id in ids.iter().skip(1).rev() {
        fs::write(
            root.join(format!("{id}.json")),
            serde_json::to_vec(&custom(id)).unwrap(),
        )
        .unwrap();
    }
    save_format(root, &custom(&ids[0]), None).unwrap();
    assert!(matches!(
        save_format(root, &custom("overflow"), None),
        Err(AppError::CatalogRejected(_))
    ));
    fs::write(root.join("z1.json"), b"{").unwrap();
    fs::write(root.join("z2.json"), b"{").unwrap();
    let catalog = list_formats(root).unwrap();
    let listed: Vec<_> = catalog
        .entries
        .into_iter()
        .filter(|entry| !entry.builtin)
        .map(|entry| entry.definition.id)
        .collect();
    assert_eq!(listed, ids);
    assert_eq!(catalog.warnings.len(), MAX_SKIPPED_DETAILS + 2);
    assert!(catalog.warnings[0].contains("bad-000.json"));
    assert!(catalog.warnings[MAX_SKIPPED_DETAILS].contains("3 more"));
    assert!(catalog.warnings.last().unwrap().contains("skipped 2 files"));
}

#[test]
fn checking_capacity_propagates_metadata_errors() {
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("missing.json");
    assert!(matches!(
        check_capacity(std::iter::once(Ok(missing))),
        Err(AppError::Other(_))
    ));
}

#[test]
fn validation_capture_and_examples_round_trip_as_a_complete_definition_snapshot() {
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().join("formats");
    let definition: FormatDefinition = serde_json::from_value(json!({
        "id": "exact-ip", "name": "確認用IP",
        "pattern": "(?P<value>2001:db8::1)", "valueGroup": "value", "validation": "ipv6",
        "examples": [{"text": "日本語 2001:db8::1", "values": ["2001:db8::1"]}]
    }))
    .unwrap();
    let saved = save_format(&directory, &definition, None).unwrap();
    assert_eq!(saved.definition, definition);
    let reopened = list_formats(&directory).unwrap().entries;
    let stored = reopened
        .iter()
        .find(|entry| entry.definition.id == "exact-ip")
        .unwrap();
    assert_eq!(stored.definition, definition);
    assert!(CompiledFormat::new(&stored.definition)
        .unwrap()
        .has_match("日本語 2001:db8::1", Some("2001:db8::1")));
}

#[test]
fn unsupported_definition_metadata_is_rejected_without_rewriting_the_file() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path();
    let path = directory.join("marker.json");
    for property in ["classifier", "classification"] {
        let mut unsupported = serde_json::to_value(custom("marker")).unwrap();
        unsupported[property] = json!({
            "kind": "ipv4-cidr", "default": "Unclassified",
            "rules": [{"cidr": "10.0.0.0/8", "label": "Private"}]
        });
        let original = serde_json::to_vec(&unsupported).unwrap();
        fs::write(&path, &original).unwrap();
        let error = list_formats(directory).unwrap().warnings.join(" ");
        assert!(error.contains("unknown field"), "{error}");
        assert!(error.contains(property), "{error}");
        assert_eq!(fs::read(&path).unwrap(), original);
    }
}
