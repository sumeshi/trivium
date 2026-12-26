use std::path::Path;

use trivium_engine::ops::projects::datetime_format::{
    preview_datetime_format, DateTimeFormatRequest,
};

use crate::common;

#[test]
fn representative_logs_import_with_expected_events_and_utc_timestamps() {
    let (_root, store) = common::workspace();
    let logs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/logs");

    for (file, timestamp, pattern, field, events) in [
        (
            "windows-security.csv",
            "TimeCreated",
            None,
            "EventId",
            [
                ("2025-12-31T23:59:59.1234567Z", "4625"),
                ("2026-01-01T00:00:02.1200000Z", "4624"),
            ],
        ),
        (
            "windows-event-viewer.csv",
            "Date and Time",
            Some("M/d/yyyy h:mm:ss a"),
            "Event ID",
            [
                ("2025-12-31T23:59:59Z", "4625"),
                ("2026-01-01T00:00:02Z", "4624"),
            ],
        ),
        (
            "apache-access.csv",
            "time",
            None,
            "request",
            [
                ("2025-12-31T23:59:58Z", "GET /login HTTP/1.1"),
                (
                    "2026-01-01T00:00:03Z",
                    "GET /files/report%20draft.pdf HTTP/1.1",
                ),
            ],
        ),
        (
            "rsyslog-ssh.jsonl",
            "/timereported",
            Some("yyyy-MM-ddTHH:mm:ss.SSSSSSZ"),
            "/syslogtag",
            [
                ("2025-12-31T23:59:57.123456Z", "sshd[4101]:"),
                ("2026-01-01T00:00:01.120000Z", "sshd[4102]:"),
            ],
        ),
        (
            "suricata-eve.jsonl",
            "/timestamp",
            None,
            "/http/url",
            [
                ("2025-12-31T23:59:58.145600Z", "/login"),
                ("2026-01-01T00:00:03.000001Z", "/files/report%20draft.pdf"),
            ],
        ),
        (
            "cloudtrail-records.json",
            "/eventTime",
            None,
            "/eventName",
            [
                ("2026-01-01T00:00:04Z", "ListBuckets"),
                ("2026-01-01T00:00:05Z", "GetBucketLocation"),
            ],
        ),
        (
            "docker.ndjson",
            "/time",
            None,
            "/log",
            [
                ("2025-12-31T23:59:58.123456789Z", "GET /login 200\n"),
                (
                    "2026-01-01T00:00:03.000000001Z",
                    "GET /files/report%20draft.pdf 200\n",
                ),
            ],
        ),
        (
            "mail-headers.csv",
            "Date",
            None,
            "Subject",
            [
                ("2025-12-31T23:59:55Z", "Report, draft"),
                ("2026-01-01T00:00:06Z", "Re: Report, draft"),
            ],
        ),
    ] {
        let project_id = common::import(&store, &logs.join(file));
        let columns = common::column_ids(&store, project_id);
        let rows = common::rows(&store, project_id);
        assert_eq!(rows.len(), events.len(), "{file}");
        let preview = preview_datetime_format(
            &store,
            DateTimeFormatRequest {
                project_id,
                column_id: common::id(&columns, timestamp),
                pattern: pattern.map(str::to_owned),
            },
        )
        .unwrap();
        assert_eq!(preview.error, None, "{file}");
        assert_eq!(preview.samples.len(), events.len(), "{file}");
        for ((row, sample), (utc, value)) in rows.iter().zip(preview.samples).zip(events) {
            assert_eq!(sample.iso.as_deref(), Some(utc), "{file}: {}", sample.text);
            assert_eq!(
                common::cell_text(row, &columns[field]),
                Some(value),
                "{file}: {field}"
            );
        }
    }
}
