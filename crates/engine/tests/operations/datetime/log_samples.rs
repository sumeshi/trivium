use std::{collections::BTreeMap, path::Path};

use serde::Deserialize;
use trivium_engine::ops::projects::{
    create_project,
    datetime_format::{preview_datetime_format, save_datetime_format, DateTimeFormatRequest},
};

use crate::common;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Log {
    time: String,
    pattern: Option<String>,
    field: String,
    events: Vec<Event>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Event {
    raw: String,
    utc: String,
    value: String,
}

#[test]
fn numeric_timestamps_require_a_unit_but_audit_identifies_its_own_format() {
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    std::fs::write(
        &path,
        r#"{"ts":"1767225598123","timestamp_ms":1767225598123,"latency":{"time":1500000000},"raw":1767225598.120,"msg":"  audit(1767225598.120:123)"}"#,
    ).unwrap();
    let id = common::import(&store, &path);
    let columns = common::column_ids(&store, id);
    let time = common::id(&columns, "/ts");
    let audit = common::id(&columns, "/msg");
    let first = &common::rows(&store, id)[0];
    for source in ["/ts", "/timestamp_ms", "/latency/time", "/raw"] {
        assert_eq!(
            first.cells[&common::id(&columns, source)].datetime_nanos,
            None,
            "{source}"
        );
    }
    let expected = Some("1767225598120000000");
    assert_eq!(first.cells[&audit].datetime_nanos.as_deref(), expected);
    assert_eq!(first.cells[&audit].datetime_fraction_digits, Some(3));
    let request = |pattern| DateTimeFormatRequest {
        project_id: id,
        column_id: time.clone(),
        pattern,
    };
    save_datetime_format(&store, request(Some("unix_ms".into())), None).unwrap();
    let applied = &common::rows(&store, id)[0];
    assert_eq!(
        applied.cells[&time].datetime_nanos.as_deref(),
        Some("1767225598123000000")
    );
    save_datetime_format(&store, request(None), Some("unix_ms")).unwrap();
    let reset = &common::rows(&store, id)[0];
    assert_eq!(reset.cells[&time].datetime_nanos, None);
    assert_eq!(common::cell_text(reset, &time), Some("1767225598123"));
}

#[test]
fn representative_logs_preserve_events_and_parse_expected_timestamps() {
    let (_root, store) = common::workspace();
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/logs");
    let cases: BTreeMap<String, Log> =
        serde_json::from_str(include_str!("../../fixtures/log_samples.json")).unwrap();

    for (file, log) in cases {
        let meta = create_project(&store, common::import_payload(&logs.join(&file)))
            .unwrap_or_else(|e| panic!("{file}: {e}"))
            .meta;
        let columns = common::column_ids(&store, meta.id);
        let time = common::id(&columns, &log.time);
        let field = common::id(&columns, &log.field);
        let detected = meta.datetime_formats.as_ref().and_then(|f| f.get(&time));
        let request = || DateTimeFormatRequest {
            project_id: meta.id,
            column_id: time.clone(),
            pattern: log.pattern.clone().or_else(|| detected.cloned()),
        };
        let preview = preview_datetime_format(&store, request()).unwrap();
        assert_eq!(preview.error, None, "{file}");
        if log.pattern.is_some() {
            assert_eq!(detected, None, "{file}");
            assert!(
                common::rows(&store, meta.id)
                    .iter()
                    .all(|row| row.cells[&time].datetime_nanos.is_none()),
                "{file}"
            );
            save_datetime_format(&store, request(), None).unwrap();
        }
        let rows = common::rows(&store, meta.id);
        assert_eq!(rows.len(), log.events.len(), "{file}");
        assert_eq!(preview.samples.len(), rows.len(), "{file}");
        for ((row, sample), expected) in rows.iter().zip(preview.samples).zip(log.events) {
            assert_eq!(sample.text, expected.raw, "{file}");
            assert_eq!(
                sample.iso.as_deref(),
                Some(expected.utc.as_str()),
                "{file}: {}",
                sample.text
            );
            let nanos = chrono::DateTime::parse_from_rfc3339(&expected.utc)
                .unwrap()
                .timestamp_nanos_opt()
                .unwrap()
                .to_string();
            assert_eq!(
                common::cell_text(row, &time),
                Some(expected.raw.as_str()),
                "{file}"
            );
            assert_eq!(
                row.cells[&time].datetime_nanos.as_deref(),
                Some(nanos.as_str()),
                "{file}: {}",
                sample.text
            );
            assert_eq!(
                common::cell_text(row, &field),
                Some(expected.value.as_str()),
                "{file}: {}",
                log.field
            );
        }
    }
}
