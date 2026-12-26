use std::{collections::BTreeMap, path::Path};

use serde::Deserialize;
use trivium_engine::ops::projects::datetime_format::{
    preview_datetime_format, DateTimeFormatRequest,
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
    utc: Option<String>,
    value: String,
}

#[test]
fn representative_logs_preserve_events_and_parse_expected_timestamps() {
    let (_root, store) = common::workspace();
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/logs");
    let cases: BTreeMap<String, Log> =
        serde_json::from_str(include_str!("../../fixtures/log_samples.json")).unwrap();

    for (file, log) in cases {
        let project_id = common::import(&store, &logs.join(&file));
        let columns = common::column_ids(&store, project_id);
        let rows = common::rows(&store, project_id);
        let field = common::id(&columns, &log.field);
        let preview = preview_datetime_format(
            &store,
            DateTimeFormatRequest {
                project_id,
                column_id: common::id(&columns, &log.time),
                pattern: log.pattern,
            },
        )
        .unwrap();
        assert_eq!(preview.error, None, "{file}");
        assert_eq!(rows.len(), log.events.len(), "{file}");
        assert_eq!(preview.samples.len(), rows.len(), "{file}");
        for ((row, sample), expected) in rows.iter().zip(preview.samples).zip(log.events) {
            assert_eq!(sample.text, expected.raw, "{file}");
            assert_eq!(sample.iso, expected.utc, "{file}: {}", sample.text);
            assert_eq!(
                common::cell_text(row, &field),
                Some(expected.value.as_str()),
                "{file}: {}",
                log.field
            );
        }
    }
}
