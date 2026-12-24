use super::*;

#[test]
fn drops_grant_only_individual_regular_data_files() {
    let root = std::env::temp_dir().join(format!("trivium-drop-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let file = root.join("events.CSV");
    let sibling = root.join("sibling.csv");
    let ignored = root.join("other.txt");
    let directory = root.join("folder.csv");
    let dotfile = root.join(".csv");
    let removed = root.join("removed.csv");
    for path in [&file, &sibling, &ignored, &dotfile, &removed] {
        std::fs::write(path, "id\n1\n").unwrap();
    }
    std::fs::create_dir(&directory).unwrap();
    let drops = DroppedSources::default();
    let paths = vec![
        file.clone(),
        directory.clone(),
        ignored.clone(),
        dotfile.clone(),
        removed.clone(),
        file.clone(),
    ];
    let position = tauri::PhysicalPosition::new(0., 0.);
    let hover = drops.event(&DragDropEvent::Enter {
        paths: paths.clone(),
        position,
    });
    assert_eq!(
        serde_json::to_value(hover).unwrap(),
        serde_json::json!({ "type": "enter", "supported": 2, "ignored": 3, "nonUtf8": 0 })
    );
    assert!(
        drops.0.lock().offered.is_none(),
        "Hover must not grant access"
    );
    std::fs::remove_file(&removed).unwrap();
    let drop = drops.event(&DragDropEvent::Drop { paths, position });
    let Some(FileDropEvent::Drop { batch, .. }) = drop else {
        panic!("missing drop");
    };
    assert_eq!(
        serde_json::to_value(drop).unwrap(),
        serde_json::json!({ "type": "drop", "batch": batch, "paths": [file], "ignored": 4, "nonUtf8": 0 })
    );
    let canonical = file.canonicalize().unwrap();
    let original = file.to_str().unwrap();
    assert!(!drops.allows(original, &canonical));
    assert!(drops.decide(batch, true, None));
    for (path, allowed) in [
        (&file, true),
        (&sibling, false),
        (&directory, false),
        (&ignored, false),
        (&dotfile, false),
    ] {
        assert_eq!(
            selected_input(path.to_str().unwrap(), |p| drops
                .allows(path.to_str().unwrap(), p))
            .is_ok(),
            allowed
        );
    }
    assert!(selected_input(directory.to_str().unwrap(), |_| true).is_err());
    let target = sibling.canonicalize().unwrap();
    let other = sibling.to_str().unwrap();
    assert!(!drops.allows(original, &target));

    let offer = |paths| {
        let Some(FileDropEvent::Drop { batch, .. }) =
            drops.event(&DragDropEvent::Drop { paths, position })
        else {
            panic!("missing drop");
        };
        batch
    };
    drops.decide(offer(vec![sibling.clone()]), false, None);
    assert!(
        drops.allows(original, &canonical),
        "blocked drops preserve retries"
    );
    assert!(!drops.allows(other, &target));
    let interrupted = offer(vec![sibling.clone()]);
    assert!(drops.decide(interrupted, true, Some(batch)));
    assert!(!drops.allows(original, &canonical));
    drops.decide(interrupted, false, Some(batch));
    assert!(drops.allows(original, &canonical));
    assert!(!drops.allows(other, &target));
    let stale = offer(vec![file.clone()]);
    let replacement = offer(vec![sibling.clone()]);
    assert!(!drops.decide(stale, true, Some(batch)));
    assert!(drops.decide(replacement, true, Some(batch)));
    assert!(!drops.allows(original, &canonical));
    drops.decide(batch, false, None);
    assert!(
        drops.allows(other, &target),
        "a stale release cannot revoke a newer drop"
    );
    drops.decide(replacement, false, None);
    assert!(
        !drops.allows(other, &target),
        "file picker replaces the drop"
    );

    drops.decide(offer(vec![file.clone(), sibling.clone()]), true, None);
    drops.consume(original);
    assert!(!drops.allows(original, &canonical));
    assert!(
        drops.allows(other, &target),
        "unprocessed files stay available for retry"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn picker_grants_are_purpose_scoped_consumed_replaced_and_expiring() {
    let root = std::env::temp_dir().join(format!("trivium-picker-{}", Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let first = root.join("first.json");
    let second = root.join("second.csv");
    std::fs::write(&first, "{}").unwrap();
    std::fs::write(&second, "a\n1\n").unwrap();
    let first_canonical = first.canonicalize().unwrap();
    let second_canonical = second.canonicalize().unwrap();
    let first_text = first.to_str().unwrap().to_owned();
    let second_text = second.to_str().unwrap().to_owned();
    let grants = PickerGrants::default();
    let now = Instant::now();

    grants.replace(
        PickerKind::Theme,
        [(first_text.clone(), first_canonical.clone())],
        now,
    );
    assert!(grants.allows(PickerKind::Theme, &first_text, &first_canonical, now));
    assert!(!grants.allows(PickerKind::Pattern, &first_text, &first_canonical, now));
    assert!(!grants.allows(PickerKind::Wallpaper, &first_text, &first_canonical, now));
    assert!(!grants.allows(PickerKind::Data, &first_text, &first_canonical, now));
    assert!(grants.take(PickerKind::Theme, &first_text, &first_canonical, now));
    assert!(!grants.allows(PickerKind::Theme, &first_text, &first_canonical, now));

    grants.replace(
        PickerKind::Theme,
        [(first_text.clone(), first_canonical.clone())],
        now,
    );
    grants.replace(
        PickerKind::Theme,
        [(second_text.clone(), second_canonical.clone())],
        now,
    );
    assert!(!grants.allows(PickerKind::Theme, &first_text, &first_canonical, now));
    assert!(grants.allows(PickerKind::Theme, &second_text, &second_canonical, now));
    grants.forget(PickerKind::Theme, &second_text, now);
    assert!(!grants.allows(PickerKind::Theme, &second_text, &second_canonical, now));

    grants.replace(
        PickerKind::Data,
        [(first_text.clone(), first_canonical.clone())],
        now,
    );
    grants.replace(
        PickerKind::Data,
        [(second_text.clone(), second_canonical.clone())],
        now,
    );
    assert!(grants.allows(PickerKind::Data, &first_text, &first_canonical, now));
    assert!(grants.allows(PickerKind::Data, &second_text, &second_canonical, now));
    assert!(grants.take(PickerKind::Data, &first_text, &first_canonical, now));
    assert!(!grants.allows(PickerKind::Data, &first_text, &first_canonical, now));
    assert!(grants.allows(PickerKind::Data, &second_text, &second_canonical, now));

    grants.replace(
        PickerKind::Preset,
        [(second_text.clone(), second_canonical.clone())],
        now,
    );
    assert!(grants.allows(
        PickerKind::Preset,
        &second_text,
        &second_canonical,
        now + PICK_GRANT_TTL - Duration::from_millis(1)
    ));
    assert!(!grants.allows(
        PickerKind::Preset,
        &second_text,
        &second_canonical,
        now + PICK_GRANT_TTL
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn data_grants_survive_long_imports_and_consume_each_selected_alias_independently() {
    let grants = PickerGrants::default();
    let now = Instant::now();
    let target = PathBuf::from("target.csv");
    grants.replace(
        PickerKind::Data,
        [
            ("first.csv".into(), target.clone()),
            ("second.csv".into(), target.clone()),
        ],
        now,
    );
    let later = now + PICK_GRANT_TTL + Duration::from_secs(1);
    assert!(!grants.take(PickerKind::Data, "other.csv", &target, later));
    assert!(!grants.take(
        PickerKind::Data,
        "first.csv",
        Path::new("changed.csv"),
        later
    ));
    assert!(grants.take(PickerKind::Data, "first.csv", &target, later));
    assert!(!grants.allows(PickerKind::Data, "first.csv", &target, later));
    assert!(grants.take(PickerKind::Data, "second.csv", &target, later));
}

#[test]
fn picker_bounds_abandoned_dialogs_without_losing_files_from_a_large_selection() {
    let grants = PickerGrants::default();
    let now = Instant::now();
    let entry = |i: usize| (i.to_string(), PathBuf::from(i.to_string()));
    for i in 0..MAX_DATA_SELECTIONS {
        grants.replace(PickerKind::Data, [entry(i)], now);
    }
    grants.replace(PickerKind::Data, (100..1100).map(entry), now);
    assert!(!grants.allows(PickerKind::Data, "0", Path::new("0"), now));
    assert!(grants.allows(PickerKind::Data, "1", Path::new("1"), now));
    for (original, path) in (100..1100).map(entry) {
        assert!(grants.take(PickerKind::Data, &original, &path, now));
    }
}

#[test]
fn picker_filters_cover_mixed_case_spellings() {
    for extension in PickerKind::Data.extensions() {
        let variants = case_variants(extension);
        assert_eq!(
            variants.iter().collect::<HashSet<_>>().len(),
            1 << extension.len()
        );
        assert!(variants
            .iter()
            .all(|variant| variant.eq_ignore_ascii_case(extension)));
    }
    for (kind, accepted, rejected) in [
        (
            PickerKind::Data,
            ["events.CSV", "events.JSONL"],
            ["events.txt", "events"],
        ),
        (
            PickerKind::Theme,
            ["theme.json", "theme.JSON"],
            ["theme.csv", "theme"],
        ),
        (PickerKind::Pattern, ["pattern.json"], ["pattern.csv"]),
        (PickerKind::Preset, ["preset.json"], ["preset.csv"]),
        (PickerKind::Iocs, ["rules.csv"], ["rules.json"]),
        (
            PickerKind::Wallpaper,
            ["image.PNG", "image.jpeg", "image.webp"],
            ["image.gif", "image"],
        ),
    ] {
        for path in accepted {
            assert!(
                kind.accepts(Path::new(path)),
                "{kind:?} should accept {path}"
            );
        }
        for path in rejected {
            assert!(
                !kind.accepts(Path::new(path)),
                "{kind:?} should reject {path}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn non_utf8_dropped_paths_are_reported_instead_of_counted_as_unsupported() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let root = std::env::temp_dir().join(format!("trivium-drop-encoding-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let valid = root.join("valid.csv");
    std::fs::write(&valid, "id\n1\n").unwrap();
    let invalid = root.join(OsString::from_vec(b"bad-\xff.csv".to_vec()));
    std::fs::write(&invalid, "id\n2\n").unwrap();
    let drops = DroppedSources::default();
    let position = tauri::PhysicalPosition::new(0., 0.);
    let hover = drops.event(&DragDropEvent::Enter {
        paths: vec![valid.clone(), invalid.clone()],
        position,
    });
    assert_eq!(
        serde_json::to_value(hover).unwrap(),
        serde_json::json!({
            "type": "enter",
            "supported": 1,
            "ignored": 0,
            "nonUtf8": 1
        })
    );
    let drop = drops.event(&DragDropEvent::Drop {
        paths: vec![valid.clone(), invalid],
        position,
    });
    let Some(FileDropEvent::Drop {
        batch,
        paths,
        ignored,
        non_utf8,
    }) = drop
    else {
        panic!("missing drop");
    };
    assert_eq!(paths, vec![valid.to_str().unwrap().to_owned()]);
    assert_eq!((ignored, non_utf8), (0, 1));
    assert!(drops
        .0
        .lock()
        .offered
        .as_ref()
        .is_some_and(|offer| { offer.id == batch && offer.files.len() == 1 }));
    std::fs::remove_dir_all(root).unwrap();
}
