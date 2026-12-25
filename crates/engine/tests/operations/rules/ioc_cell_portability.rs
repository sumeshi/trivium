use crate::common;
use std::{
    fs,
    path::{Path, PathBuf},
};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use serde_json::Value;
use trivium_engine::{
    error::AppError,
    ioc::read_ioc_csv,
    jobs::JobContext,
    models::{IocCellMatch, IocEntry, ProjectMeta},
    ops::{
        export::{export_project, ExportProjectPayload, ExportResult},
        flags::{update_annotation, UpdateAnnotationPayload},
        group::open_group_csv,
        iocs::{
            export_iocs, import_iocs, save_iocs, ExportIocsPayload, ImportIocsPayload,
            SaveIocsPayload,
        },
        projects::{create_project, CreateProjectPayload},
        rows::{query_project_rows, QueryRowsPayload, QuerySpec},
    },
    storage::{load_flags, load_setting_bytes, project_revision},
    store::ProjectsStore,
};
use uuid::Uuid;

struct Fixture {
    root: tempfile::TempDir,
    store: ProjectsStore,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
        Self { root, store }
    }
    fn case(&self, name: &str, body: &str) -> ProjectMeta {
        let source = self.root.path().join(name);
        fs::write(&source, body).unwrap();
        let meta = create_project(&self.store, crate::common::import_payload(&source))
            .unwrap()
            .meta;
        save_iocs(
            &self.store,
            SaveIocsPayload {
                project_id: meta.id,
                expected: vec![].into(),
                entries: vec![IocEntry {
                    flag: "safe".into(),
                    tag: "kept".into(),
                    query: "literal".into(),
                    pending_apply: false,
                    cell: None,
                }],
            },
        )
        .unwrap();
        update_annotation(
            &self.store,
            UpdateAnnotationPayload {
                project_id: meta.id,
                row_index: 0,
                patch: AnnotationPatch {
                    flag: Some("safe".into()),
                    memo: Some(Some("manual note".into())),
                    tags: Some(vec!["manual".into()]),
                    bookmarked: Some(true),
                    ..Default::default()
                },
            },
        )
        .unwrap();
        meta
    }
    fn import(&self, id: Uuid, path: &Path) -> Result<Vec<IocEntry>, AppError> {
        import_iocs(
            &self.store,
            ImportIocsPayload {
                project_id: id,
                expected: trivium_engine::ioc::load_ioc_entries(&self.store.project_dir(&id))
                    .unwrap()
                    .into(),
                path: path.to_string_lossy().into(),
            },
        )
    }
    fn export(&self, id: Uuid, path: &Path, entries: Vec<IocEntry>) -> Result<(), AppError> {
        export_iocs(
            &self.store,
            ExportIocsPayload {
                project_id: id,
                destination: path.to_string_lossy().into(),
                entries: Some(entries),
                allow_overwrite: true,
            },
        )
    }
    fn round_trip(
        &self,
        project_id: Uuid,
        name: &str,
        columns: Option<Vec<String>>,
        annotated: bool,
    ) -> (PathBuf, ExportResult, ProjectMeta) {
        let destination = self.root.path().join(name);
        let result = export_project(
            &self.store,
            ExportProjectPayload {
                project_id,
                destination: destination.to_string_lossy().into_owned(),
                allow_overwrite: false,
                scope: None,
                spec: Default::default(),
                columns,
                row_indices: None,
                include_annotations: Some(annotated),
            },
        )
        .unwrap();
        let imported = create_project(
            &self.store,
            CreateProjectPayload {
                restore_annotations: Some(annotated),
                ..common::import_payload(&destination)
            },
        )
        .unwrap()
        .meta;
        (destination, result, imported)
    }
    fn group(&self, source: &ProjectMeta, names: &[&str], time: Option<&str>) -> ProjectMeta {
        let request = serde_json::json!({
            "projectId": source.id,
            "groupColumns": names.iter().map(|name| column(source, name)).collect::<Vec<_>>(),
            "timeColumn": time.map(|name| column(source, name))
        });
        open_group_csv(
            &self.store,
            serde_json::from_value(request).unwrap(),
            &JobContext::none(),
        )
        .unwrap()
        .meta
    }
    fn snapshot(&self, id: Uuid) -> (Vec<u8>, Value, u64) {
        let path = self.store.project_dir(&id);
        (
            load_setting_bytes(&path, "iocs").unwrap().unwrap(),
            serde_json::to_value(load_flags(&self.store.database_path(&id)).unwrap()).unwrap(),
            project_revision(&path).unwrap(),
        )
    }
}

fn cell(column: &str, value: &str) -> IocEntry {
    IocEntry {
        flag: "critical".into(),
        tag: "portable".into(),
        query: String::new(),
        pending_apply: false,
        cell: Some(IocCellMatch {
            kind: None,
            column: column.into(),
            value: value.into(),
        }),
    }
}
fn column<'a>(meta: &'a ProjectMeta, source: &str) -> &'a str {
    &meta
        .columns
        .iter()
        .find(|column| column.source == source)
        .unwrap()
        .id
}
fn write_cell_csv(path: &Path, source: &str, value: &str) {
    let mut writer = csv::Writer::from_path(path).unwrap();
    writer
        .write_record(["flag", "tag", "query", "column", "value"])
        .unwrap();
    writer
        .write_record(["critical", "portable", "", source, value])
        .unwrap();
    writer.flush().unwrap();
}

#[test]
fn malformed_quotes_never_replace_saved_iocs_but_quoted_multiline_values_import() {
    let fixture = Fixture::new();
    let project = fixture.case("events.csv", "host\nalpha\nbeta\n");
    let path = fixture.root.path().join("rules.csv");
    let saved = fixture.snapshot(project.id);
    for (bad, message) in [
        ("\"sample", "Unterminated quoted CSV field"),
        ("\"sample\"suffix", "Unexpected text after a closing quote"),
    ] {
        fs::write(
            &path,
            format!(
                "flag,tag,query,column,value\r\nsafe,valid,alpha,,\r\ncritical,bad,,host,{bad}"
            ),
        )
        .unwrap();
        let error = fixture.import(project.id, &path).unwrap_err().to_string();
        assert!(
            error.contains(message) && error.contains("line 3"),
            "{error}"
        );
        assert_eq!(fixture.snapshot(project.id), saved);
    }

    let exact = "alpha\r\n\"beta\",gamma";
    write_cell_csv(&path, "host", exact);
    let imported = fixture.import(project.id, &path).unwrap();
    assert_eq!(imported.len(), 1);
    assert_eq!(imported[0].cell.as_ref().unwrap().value, exact);
    assert_eq!(fixture.snapshot(project.id).1, saved.1);
}

#[test]
fn csv_source_names_and_json_pointers_follow_fields_across_reordered_cases() {
    for (first_name, first_body, next_name, next_body, source) in [
        (
            "first.csv",
            "first,message\nunused,literal\n",
            "next.csv",
            "message,first\nliteral,unused\n",
            "message",
        ),
        (
            "first.json",
            r#"{"a/b":{"~":"literal"},"id":1}"#,
            "next.json",
            r#"{"id":1,"a/b":{"~":"literal"}}"#,
            "/a~1b/~0",
        ),
    ] {
        let fixture = Fixture::new();
        let first = fixture.case(first_name, first_body);
        let next = fixture.case(next_name, next_body);
        let old_id = column(&first, source);
        let new_id = column(&next, source);
        assert_ne!(
            old_id, new_id,
            "the fixture must actually reorder internal IDs"
        );
        let value = " \"literal\" C:\\Windows\\日本語\r\n ";
        let output = fixture.root.path().join("portable.csv");
        fixture
            .export(first.id, &output, vec![cell(old_id, value)])
            .unwrap();
        let exported = read_ioc_csv(&output).unwrap();
        assert_eq!(exported[0].cell.as_ref().unwrap().column, source);
        let before = fixture.snapshot(next.id);
        let imported = fixture.import(next.id, &output).unwrap();
        assert_eq!(
            imported,
            [IocEntry {
                pending_apply: true,
                ..cell(new_id, value)
            }]
        );
        assert_eq!(fixture.snapshot(next.id).1, before.1);
        assert_eq!(fixture.snapshot(next.id).2, before.2);
        // Re-exporting the imported API rule still writes the stable source.
        let second_output = fixture.root.path().join("portable-again.csv");
        fixture.export(next.id, &second_output, imported).unwrap();
        assert_eq!(fs::read(output).unwrap(), fs::read(second_output).unwrap());
    }
}

#[test]
fn typed_cell_rules_survive_csv_and_settings_and_invalid_types_are_rejected() {
    use trivium_engine::models::CellKind;

    let fixture = Fixture::new();
    let first = fixture.case("first.json", r#"{"v":"1","id":1}"#);
    let next = fixture.case("next.json", r#"{"id":1,"v":"1"}"#);
    let mut rule = cell(column(&first, "/v"), "1");
    rule.cell.as_mut().unwrap().kind = Some(CellKind::String);
    let output = fixture.root.path().join("typed.csv");
    fixture.export(first.id, &output, vec![rule]).unwrap();
    let imported = fixture.import(next.id, &output).unwrap();
    let literal = imported[0].cell.as_ref().unwrap();
    assert_eq!(literal.column, column(&next, "/v"));
    assert_eq!(literal.kind, Some(CellKind::String));
    for kind in [
        "integer", "null", "missing", "mixed", "float", "bool", "object", "array",
    ] {
        fs::write(
            &output,
            format!("flag,tag,query,column,value,kind\ncritical,test,,/v,1,{kind}\n"),
        )
        .unwrap();
        assert!(fixture.import(next.id, &output).is_err());
    }
    assert_eq!(
        trivium_engine::ioc::load_ioc_entries(&fixture.store.project_dir(&next.id)).unwrap(),
        imported
    );
}

#[test]
fn csv_import_treats_id_like_names_as_sources_and_never_falls_back_to_ids() {
    let fixture = Fixture::new();
    let meta = fixture.case("collision.csv", "ordinary,c000001\nfirst,literal\n");
    let actual_id = column(&meta, "c000001");
    assert_eq!(actual_id, "c000002");
    let csv = fixture.root.path().join("collision-rule.csv");
    write_cell_csv(&csv, "c000001", "literal");
    assert_eq!(
        fixture.import(meta.id, &csv).unwrap(),
        [IocEntry {
            pending_apply: true,
            ..cell(actual_id, "literal")
        }]
    );
    let before = fixture.snapshot(meta.id);
    // c000002 is a valid ID, but not a source name in this case.
    write_cell_csv(&csv, "c000002", "literal");
    let error = fixture.import(meta.id, &csv).unwrap_err().to_string();
    assert!(
        error.contains("source column") && error.contains("not found"),
        "{error}"
    );
    assert_eq!(fixture.snapshot(meta.id), before);
    let output = fixture.root.path().join("collision-export.csv");
    fixture
        .export(meta.id, &output, vec![cell(actual_id, "literal")])
        .unwrap();
    assert_eq!(
        read_ioc_csv(&output).unwrap()[0]
            .cell
            .as_ref()
            .unwrap()
            .column,
        "c000001"
    );
}

#[test]
fn ambiguous_and_unnamed_sources_never_replace_rules_exports_or_annotations() {
    for (body, source, expected) in [
        ("message,message\nliteral,other\n", "message", "ambiguous"),
        (",first\nliteral,other\n", "", "unnamed"),
        ("  ,first\nliteral,other\n", "  ", "unnamed"),
    ] {
        let fixture = Fixture::new();
        let meta = fixture.case("ambiguous.csv", body);
        let before = fixture.snapshot(meta.id);
        let output = fixture.root.path().join("existing.csv");
        fs::write(&output, "existing output\n").unwrap();
        let error = fixture
            .export(meta.id, &output, vec![cell(&meta.columns[0].id, "literal")])
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{error}");
        assert_eq!(fs::read_to_string(output).unwrap(), "existing output\n");
        let input = fixture.root.path().join("invalid-source.csv");
        write_cell_csv(&input, source, "literal");
        assert!(fixture.import(meta.id, &input).is_err());
        assert_eq!(fixture.snapshot(meta.id), before);
    }
}

#[test]
fn projected_case_collisions_are_not_portable_search_scopes() {
    let fixture = Fixture::new();
    let rules = fixture.root.path().join("query.csv");
    for (file, data, source, excluded) in [
        ("ip.csv", "ip,IP\na,b\n", "ip", "IP"),
        ("ip.jsonl", "{\"ip\":\"a\",\"IP\":\"b\"}\n", "/ip", "/IP"),
    ] {
        let input = fixture.root.path().join(file);
        fs::write(&input, data).unwrap();
        let meta = create_project(
            &fixture.store,
            serde_json::from_value(serde_json::json!({
                "path":input, "importOptions":{"excludedColumns":[[1,excluded]]},
            }))
            .unwrap(),
        )
        .unwrap()
        .meta;
        let plain = fixture.case("plain.csv", "ip\na\n");
        fixture
            .export(plain.id, &rules, vec![query_rule("ip:a")])
            .unwrap();
        for project in [&meta, &fixture.group(&meta, &[source], None)] {
            assert!(fixture.import(project.id, &rules).is_err());
            assert!(fixture
                .export(project.id, &rules, vec![query_rule("ip:a")])
                .is_err());
        }
        fixture
            .export(meta.id, &rules, vec![cell(column(&meta, source), "a")])
            .unwrap();
        assert!(fixture.import(meta.id, &rules).is_ok());
    }
}

#[test]
fn a_projected_duplicate_is_not_a_portable_ioc_name_even_after_grouping() {
    let fixture = Fixture::new();
    let input = fixture.root.path().join("ip.csv");
    fs::write(&input, "ip,ip\na,b\n").unwrap();
    let mut payload = crate::common::import_payload(&input);
    payload.import_options = Some(trivium_engine::import::options::ImportOptions {
        excluded_columns: vec![(0, "ip".into())],
        ..Default::default()
    });
    let meta = create_project(&fixture.store, payload).unwrap().meta;
    let rules = fixture.root.path().join("rules.csv");
    for project in [&meta, &fixture.group(&meta, &["ip"], None)] {
        let id = column(project, "ip");
        write_cell_csv(&rules, "ip", "a");
        let original = fs::read(&rules).unwrap();
        assert!(fixture.import(project.id, &rules).is_err());
        for rule in [
            cell(id, "a"),
            query_rule("ip:a"),
            query_rule(&format!("{id}:a")),
        ] {
            assert!(fixture.export(project.id, &rules, vec![rule]).is_err());
        }
        assert_eq!(fs::read(&rules).unwrap(), original);
    }
}

#[test]
fn unnamed_csv_headers_keep_their_source_identity_and_named_ioc_bindings_after_export() {
    let fixture = Fixture::new();
    let first = fixture.case("original.csv", "id,,column 2\nx,left,right\n");
    let rule = fixture.root.path().join("rules.csv");
    fixture
        .export(
            first.id,
            &rule,
            vec![cell(column(&first, "column 2"), "right")],
        )
        .unwrap();
    for (name, annotated) in [("plain.csv", false), ("annotated.csv", true)] {
        let (_, result, imported) = fixture.round_trip(first.id, name, None, annotated);
        assert!(result
            .columns
            .ends_with(&["id".into(), "".into(), "column 2".into()]));
        assert!(result.warnings.is_empty());
        assert_eq!(imported.columns[imported.columns.len() - 2].source, "");
        let entries = fixture.import(imported.id, &rule).unwrap();
        assert_eq!(
            entries[0].cell,
            Some(IocCellMatch {
                kind: None,
                column: column(&imported, "column 2").into(),
                value: "right".into()
            })
        );
    }
    let (path, result, imported) = fixture.round_trip(
        first.id,
        "unnamed-only.csv",
        Some(vec![column(&first, "").into()]),
        false,
    );
    assert_eq!(result.columns, [""]);
    assert_eq!(fs::read_to_string(path).unwrap(), "\"\"\nleft\n");
    assert_eq!(imported.columns[0].source, "");
    assert_eq!(imported.total_records, 1);
}

#[test]
fn group_headers_do_not_bind_omitted_source_rules_to_metrics_or_unnamed_columns() {
    let fixture = Fixture::new();
    let source = fixture.case(
        "events.csv",
        concat!(
            "category,,column 2,Count,count (2),First seen,Last seen,time\n",
            "X,key,none,5,a,b,c,2026-01-01T00:00:00Z\n",
            "X,key,none,4,a,b,c,2026-01-01T00:01:00Z\n",
            "Y,none,key,2,a,b,c,2026-01-01T00:02:00Z\n",
        ),
    );
    let group = |names: &[&str]| fixture.group(&source, names, Some("time"));
    let omitted = group(&["category", ""]);
    assert_eq!(
        omitted
            .columns
            .iter()
            .map(|c| c.source.as_str())
            .collect::<Vec<_>>(),
        [
            "category",
            "",
            "Count (3)",
            "First seen (2)",
            "Last seen (2)"
        ]
    );
    let retained = group(&["category", "", "column 2", "Count"]);
    let path = fixture.root.path().join("rule.csv");
    for (name, value) in [("Count", "2"), ("column 2", "key")] {
        fixture
            .export(source.id, &path, vec![cell(column(&source, name), value)])
            .unwrap();
        let error = fixture.import(omitted.id, &path).unwrap_err().to_string();
        assert!(error.contains("was not found"), "{error}");
        let entries = fixture.import(retained.id, &path).unwrap();
        assert_eq!(entries[0].cell, cell(column(&retained, name), value).cell);
    }
}

#[test]
fn projected_annotation_exports_do_not_reuse_omitted_source_names() {
    let fixture = Fixture::new();
    let source = fixture.case(
        "events.csv",
        "event,trivium-memo,trivium-memo_3\nX,no,other\nY,manual note,no\n",
    );
    let rule = fixture.root.path().join("rule.csv");
    fixture
        .export(
            source.id,
            &rule,
            vec![cell(column(&source, "trivium-memo"), "manual note")],
        )
        .unwrap();
    let (_, _, result) = fixture.round_trip(
        source.id,
        "subset.csv",
        Some(vec![column(&source, "event").into()]),
        true,
    );
    assert_eq!(result.columns[3].source, "trivium-memo_4");
    assert!(fixture.import(result.id, &rule).is_err());
    let (_, _, repeat) = fixture.round_trip(
        result.id,
        "again.csv",
        Some(vec![column(&result, "event").into()]),
        true,
    );
    assert_eq!(repeat.columns[3].source, "trivium-memo_5");
    assert!(fixture.import(repeat.id, &rule).is_err());
}

#[test]
fn nested_group_metrics_do_not_recycle_source_names() {
    let fixture = Fixture::new();
    let source = fixture.case(
        "events.csv",
        "category,event,Count,Count (3)\nX,x,5,4\nX,y,4,5\nY,z,2,2\n",
    );
    let first = fixture.group(&source, &["category", "event"], None);
    let second = fixture.group(&first, &["category"], None);
    assert_eq!(first.columns[2].source, "Count (4)");
    assert_eq!(second.columns[1].source, "Count (5)");
    let path = fixture.root.path().join("rule.csv");
    for name in ["Count", "Count (3)"] {
        write_cell_csv(&path, name, "2");
        assert!(fixture.import(second.id, &path).is_err());
    }
}

#[test]
fn json_empty_keys_keep_their_distinct_pointer_headers() {
    let fixture = Fixture::new();
    let source = fixture.case(
        "events.jsonl",
        r#"{"host":"a","":{"host":"b","":{"host":"c"}}}"#,
    );
    let names = ["/host", "//host", "///host"];
    let all = fixture.group(&source, &names, None);
    let subset = fixture.group(&source, &names[1..], None);
    let rule = fixture.root.path().join("rule.csv");
    for (i, name) in names.iter().enumerate() {
        write_cell_csv(&rule, name, "a");
        let imported = fixture.import(all.id, &rule).unwrap();
        assert_eq!(imported[0].cell, cell(&all.columns[i].id, "a").cell);
    }
    write_cell_csv(&rule, "/host", "a");
    assert!(fixture.import(subset.id, &rule).is_err());
}

fn query_rule(query: &str) -> IocEntry {
    IocEntry {
        flag: "critical".into(),
        tag: "review".into(),
        query: query.into(),
        cell: None,
        pending_apply: false,
    }
}

#[test]
fn query_ioc_csv_keeps_the_original_column_across_reordered_sources() {
    let fixture = Fixture::new();
    let first = fixture.case(
        "first.csv",
        "host,message\nalpha beta,clear\ngamma,clear\nclear,alpha beta\nclear,gamma\n",
    );
    let next = fixture.case(
        "next.csv",
        "message,host\nclear,alpha beta\nclear,gamma\nalpha beta,clear\ngamma,clear\n",
    );
    let rule = query_rule(r#"C000001:"alpha beta"|gamma -c000002:"blocked phrase""#);
    let output = fixture.root.path().join("queries.csv");
    fixture
        .export(first.id, &output, vec![rule.clone()])
        .unwrap();
    let imported = fixture.import(next.id, &output).unwrap();
    assert_eq!(
        imported[0].query,
        r#"host:"alpha beta"|gamma -message:"blocked phrase""#
    );
    for (project_id, query) in [(first.id, rule.query), (next.id, imported[0].query.clone())] {
        let page = query_project_rows(
            &fixture.store,
            QueryRowsPayload {
                project_id,
                spec: QuerySpec {
                    filters: QueryFilters {
                        search: Some(query),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(
            page.rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            [0, 1]
        );
    }
    let exported_again = fixture.root.path().join("queries-again.csv");
    fixture.export(next.id, &exported_again, imported).unwrap();
    assert_eq!(fs::read(output).unwrap(), fs::read(exported_again).unwrap());
}

#[test]
fn query_ioc_csv_rejects_legacy_positional_scopes_without_replacing_saved_rules() {
    let fixture = Fixture::new();
    let meta = fixture.case(
        "target.csv",
        "host,c000000,c12345,c0000001,c000001_service\nalpha,clear,clear,clear,clear\n",
    );
    let source = fixture.root.path().join("legacy.csv");
    let before = fixture.snapshot(meta.id);
    for query in ["-C000001:alpha", "\u{feff} C000001:alpha"] {
        fs::write(
            &source,
            format!("flag,tag,query,column,value\ncritical,a,host:alpha,,\ncritical,z,{query},,\n"),
        )
        .unwrap();
        let error = fixture.import(meta.id, &source).unwrap_err().to_string();
        assert!(
            error.contains("project-specific ID") && error.contains("C000001"),
            "{error}"
        );
        assert_eq!(fixture.snapshot(meta.id), before);
    }

    let portable = r#"host:alpha c000000:clear c12345:clear c0000001:clear c000001_service:clear "c000001:literal" @tag:review"#;
    let mut writer = csv::Writer::from_path(&source).unwrap();
    writer
        .write_record(["flag", "tag", "query", "column", "value"])
        .unwrap();
    writer
        .write_record(["critical", "review", portable, "", ""])
        .unwrap();
    writer.flush().unwrap();
    assert_eq!(fixture.import(meta.id, &source).unwrap()[0].query, portable);
}

#[test]
fn query_ioc_import_checks_every_named_scope_before_replacing_existing_rules() {
    let fixture = Fixture::new();
    let meta = fixture.case("target.csv", "host,host,service\nleft,right,clear\n");
    let source = fixture.root.path().join("queries.csv");
    let before = fixture.snapshot(meta.id);
    for (query, expected) in [
        ("hostname:needle", "unknown query column"),
        ("host:left", "Ambiguous search column"),
    ] {
        fs::write(
            &source,
            format!(
                "flag,tag,query,column,value\ncritical,a,service:clear,,\ncritical,b,{query},,\n"
            ),
        )
        .unwrap();
        let error = fixture.import(meta.id, &source).unwrap_err().to_string();
        assert!(
            error.contains("IOC rule 2") && error.contains(expected),
            "{error}"
        );
        assert_eq!(fixture.snapshot(meta.id), before);
    }
}

#[test]
fn query_ioc_csv_rejects_unshareable_sources_before_overwriting() {
    for header in [
        "host,host",
        "host name,other",
        "@tag,other",
        "c000002,other",
        ",other",
    ] {
        let fixture = Fixture::new();
        let meta = fixture.case("source.csv", &format!("{header}\nalpha,clear\n"));
        let output = fixture.root.path().join("existing.csv");
        fs::write(&output, "existing output\n").unwrap();
        let error = fixture
            .export(meta.id, &output, vec![query_rule("c000001:alpha")])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("cannot be shared") && error.contains("c000001"),
            "{error}"
        );
        assert_eq!(fs::read_to_string(output).unwrap(), "existing output\n");
    }
}

#[test]
fn quoted_generated_labels_do_not_make_unnamed_columns_portable() {
    let fixture = Fixture::new();
    let unnamed = fixture.case("unnamed.csv", ",message\nalpha,clear\nclear,alpha\n");
    let named = fixture.case("named.csv", "message,column 1\nalpha,clear\nclear,alpha\n");
    let query = r#""column 1":alpha"#;
    save_iocs(
        &fixture.store,
        SaveIocsPayload {
            project_id: unnamed.id,
            expected: trivium_engine::ioc::load_ioc_entries(
                &fixture.store.project_dir(&unnamed.id),
            )
            .unwrap()
            .into(),
            entries: vec![query_rule(query)],
        },
    )
    .unwrap();
    let matching_rows = |project_id, search: &str| {
        query_project_rows(
            &fixture.store,
            QueryRowsPayload {
                project_id,
                spec: QuerySpec {
                    filters: QueryFilters {
                        search: Some(search.into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap()
        .rows
        .into_iter()
        .map(|row| row.row_index)
        .collect::<Vec<_>>()
    };
    assert_eq!(matching_rows(unnamed.id, query), [0]);
    assert_eq!(matching_rows(unnamed.id, "c000001:alpha"), [0]);
    let original = fixture.snapshot(unnamed.id);
    let output = fixture.root.path().join("portable-query.csv");
    fs::write(&output, "existing output\n").unwrap();
    let error = fixture
        .export(unnamed.id, &output, vec![query_rule(query)])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("column 1") && error.contains("unnamed source column"),
        "{error}"
    );
    assert_eq!(fs::read_to_string(&output).unwrap(), "existing output\n");

    // A real heading remains portable, but the unnamed source's generated
    // label cannot be mistaken for it when that CSV is later imported.
    fixture
        .export(named.id, &output, vec![query_rule(query)])
        .unwrap();
    let named_rule = fixture.import(named.id, &output).unwrap();
    assert_eq!(named_rule[0].query, query);
    assert_eq!(matching_rows(named.id, &named_rule[0].query), [1]);
    let error = fixture.import(unnamed.id, &output).unwrap_err().to_string();
    assert!(
        error.contains("column 1") && error.contains("unnamed source column"),
        "{error}"
    );
    assert_eq!(fixture.snapshot(unnamed.id), original);
}

#[test]
fn imported_queries_cannot_bind_to_display_only_names() {
    let fixture = Fixture::new();
    let path = fixture.root.path().join("ioc.csv");
    let source = fixture.case("source.csv", "User (column 2),Host name\na,b\n");
    for (file, data) in [
        ("target.csv", "User,User ,Host  name\na,b,c\n"),
        (
            "target.jsonl",
            r#"{"User":"a","User ":"b","Host  name":"c"}"#,
        ),
    ] {
        let target = fixture.case(file, data);
        let before = fixture.snapshot(target.id);
        let prefix = if file.ends_with(".jsonl") { "/" } else { "" };
        for (query, original) in [
            (r#""User (column 2)":b"#, format!(r#""{prefix}User ":b"#)),
            (r#""Host name":c"#, format!(r#""{prefix}Host  name":c"#)),
        ] {
            fixture
                .export(source.id, &path, vec![query_rule(query)])
                .unwrap();
            assert!(fixture.import(target.id, &path).is_err());
            assert_eq!(fixture.snapshot(target.id), before);
            // The same local search is shareable once bound to the actual source.
            fixture
                .export(target.id, &path, vec![query_rule(query)])
                .unwrap();
            let exported = read_ioc_csv(&path).unwrap();
            assert_eq!(exported[0].query, original);
        }
        assert!(fixture.import(target.id, &path).is_ok());
    }
}

#[test]
fn query_ioc_csv_exports_json_display_names_as_source_pointers() {
    let fixture = Fixture::new();
    let first = fixture.case(
        "source.jsonl",
        "{\"actor\":{\"name\":\"alpha\"},\"actor name\":{\"id\":\"alpha\"}}\n{\"actor\":{\"name\":\"clear\"},\"actor name\":{\"id\":\"clear\"}}\n",
    );
    let next = fixture.case(
        "target.csv",
        "actor/name,/actor/name,actor name/id,/actor name/id\nalpha,clear,alpha,clear\nclear,alpha,clear,alpha\n",
    );
    let original = ["actor/name:alpha|beta", r#""actor name/id":alpha|beta"#];
    let expected = ["/actor/name:alpha|beta", r#""/actor name/id":alpha|beta"#];
    let output = fixture.root.path().join("rules.csv");
    fixture
        .export(
            first.id,
            &output,
            original.iter().map(|query| query_rule(query)).collect(),
        )
        .unwrap();
    let exported = read_ioc_csv(&output).unwrap();
    assert_eq!(
        exported
            .iter()
            .map(|rule| rule.query.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let imported = fixture.import(next.id, &output).unwrap();
    assert_eq!(
        imported
            .iter()
            .map(|rule| rule.query.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let matches = |project_id, search: &str| {
        query_project_rows(
            &fixture.store,
            QueryRowsPayload {
                project_id,
                spec: QuerySpec {
                    filters: QueryFilters {
                        search: Some(search.into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap()
        .rows
        .into_iter()
        .map(|row| row.row_index)
        .collect::<Vec<_>>()
    };
    for (old, canonical) in original.into_iter().zip(expected) {
        assert_eq!(matches(first.id, old), [0]);
        assert_eq!(matches(next.id, old), [0]);
        assert_eq!(matches(next.id, canonical), [1]);
    }
    let alias_only = fixture.case(
        "alias-only.jsonl",
        "{\"\":{\"actor\":{\"name\":\"alpha\"}}}\n",
    );
    assert_eq!(matches(alias_only.id, expected[0]), [0]);
    let before = fixture.snapshot(alias_only.id);
    let error = fixture
        .import(alias_only.id, &output)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(r#"source column "/actor/name" was not found"#),
        "{error}"
    );
    assert_eq!(fixture.snapshot(alias_only.id), before);
}

#[test]
fn computed_and_generated_columns_cannot_take_the_place_of_omitted_headers() {
    let fixture = Fixture::new();
    let rules = fixture.root.path().join("rules.csv");
    let source = fixture.case("source.csv", "host,Count,column 1\na,1,1\na,1,1\nb,2,2\n");
    let path = fixture.root.path().join("projected.csv");
    fs::write(&path, "host,Count\na,1\na,1\nb,2\n").unwrap();
    let project = |options: Value| {
        create_project(
            &fixture.store,
            serde_json::from_value(serde_json::json!({"path":path,"importOptions":options}))
                .unwrap(),
        )
        .unwrap()
        .meta
    };
    let projected = project(serde_json::json!({"excludedColumns":[[1,"Count"]]}));
    let grouped = fixture.group(&projected, &["host"], None);
    let generated = project(serde_json::json!({"hasHeaders":false}));
    for (target, name) in [(&grouped, "Count"), (&generated, "column 1")] {
        assert!(target.columns.iter().any(|c| c.source == name));
        for rule in [
            cell(column(&source, name), "2"),
            query_rule(&format!(r#""{name}":2"#)),
        ] {
            fixture.export(source.id, &rules, vec![rule]).unwrap();
            assert!(fixture.import(target.id, &rules).is_err());
        }
    }
}
