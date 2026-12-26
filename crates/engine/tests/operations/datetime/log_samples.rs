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
fn unix_detection_requires_a_matching_name_and_consistent_unit_and_can_be_reset() {
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    std::fs::write(&path, r#"{"ts":"1767225598123","eventId":1767225598123,"timestamp":1767225598,"time_ms":1767225598,"audit":"  audit(1767225598.120:123)"}
{"ts":"1767225600000","eventId":1767225600000,"timestamp":1767225600000,"time_ms":1767225600,"audit":"audit(1767225600.001:124)"}
"#).unwrap();
    let meta = create_project(&store, common::import_payload(&path))
        .unwrap()
        .meta;
    let columns = common::column_ids(&store, meta.id);
    let time = common::id(&columns, "/ts");
    let audit = common::id(&columns, "/audit");
    assert_eq!(
        meta.datetime_formats,
        Some(BTreeMap::from([(time.clone(), "unix_ms".into())]))
    );
    let first = &common::rows(&store, meta.id)[0];
    assert_eq!(
        first.cells[&time].datetime_nanos.as_deref(),
        Some("1767225598123000000")
    );
    assert_eq!(first.cells[&audit].datetime_fraction_digits, Some(3));
    save_datetime_format(
        &store,
        DateTimeFormatRequest {
            project_id: meta.id,
            column_id: time.clone(),
            pattern: None,
        },
        Some("unix_ms"),
    )
    .unwrap();
    let first = &common::rows(&store, meta.id)[0];
    assert_eq!(first.cells[&time].datetime_nanos, None);
    assert_eq!(common::cell_text(first, &time), Some("1767225598123"));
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
