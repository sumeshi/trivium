//! Reports share query membership and retain complete source-cell values.
use std::{fs, path::Path};

use trivium_engine::{
    ops::{
        flags::{update_flag, UpdateFlagPayload},
        projects::{create_project, CreateProjectPayload},
        report::{build_report, BuildReportPayload},
        rows::QuerySpec,
    },
    store::ProjectsStore,
};
use uuid::Uuid;

fn payload(project_id: Uuid, destination: &Path) -> BuildReportPayload {
    BuildReportPayload {
        project_id,
        columns: None,
        spec: QuerySpec::default(),
        destination: destination.to_string_lossy().into(),
        allow_overwrite: false,
    }
}

fn annotate(store: &ProjectsStore, project_id: Uuid, row_index: usize) {
    update_flag(
        store,
        UpdateFlagPayload {
            project_id,
            row_index,
            flag: Some("critical".into()),
            memo: Some(Some("Evidence <alice@example.org>".into())),
            tags: None,
            bookmarked: None,
        },
    )
    .unwrap();
}

#[test]
fn filtered_report_statistics_cover_matching_rows_including_unannotated_matches() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let source = root.path().join("scope.csv");
    let bytes = "scope,Source & Value\nkeep,alpha\nkeep,beta\ndrop,excluded-secret\n";
    fs::write(&source, bytes).unwrap();
    let imported = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap();
    let id = imported.meta.id;
    annotate(&store, id, 0);
    annotate(&store, id, 2);
    for (index, (search, search_column, hits, expected_values)) in [
        ("c000001:keep", Some("c000001"), 2, vec!["alpha", "beta"]),
        ("keep", None, 2, vec!["alpha", "beta"]),
        ("keep", Some("c000002"), 0, vec![]),
        ("absent", Some("c000001"), 0, vec![]),
    ]
    .into_iter()
    .enumerate()
    {
        let destination = root.path().join(format!("{index}.html"));
        let mut request = payload(id, &destination);
        request.spec.search = Some(search.into());
        request.columns = Some(vec!["c000002".into()]);
        request.spec.search_columns = search_column.map(|column| vec![column.into()]);
        let result = build_report(&store, request).unwrap();
        assert_eq!(result.hit_rows, hits);
        assert_eq!(result.flagged_in_matches, usize::from(hits > 0));
        let html = fs::read_to_string(&destination).unwrap();
        if hits > 0 {
            assert!(html.contains("<th>Source &amp; Value</th>"));
        }
        let stats = html.split("<section class=\"stats\">").nth(1).unwrap();
        assert!(!stats.contains("excluded-secret"));
        assert!(stats.contains(&format!(
            "<tr data-column=\"c000002\"><td>Source &amp; Value</td><td>{}</td><td>0</td><td>{hits}</td>",
            if hits == 0 { "null" } else { "string" }
        )));
        for value in expected_values {
            assert!(stats.contains(&format!("<tr><td>{value}</td><td>1</td></tr>")));
        }
    }
    assert_eq!(fs::read_to_string(source).unwrap(), bytes);
}

#[test]
fn sorted_report_rows_keep_full_unicode_and_escape_source_fields_and_notes() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let source = root.path().join("values.csv");
    let text = format!(
        "{}<CommandLine>whoami & \"test\"</CommandLine>END_OF_FIELD  line\r\n\tend  ",
        "雪😀".repeat(300)
    );
    let mut writer = csv::Writer::from_path(&source).unwrap();
    writer.write_record(["order", "value"]).unwrap();
    writer.write_record(["1", &text]).unwrap();
    writer.write_record(["2", "second-row"]).unwrap();
    writer.flush().unwrap();
    drop(writer);
    let original = fs::read(&source).unwrap();
    let imported = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap();
    annotate(&store, imported.meta.id, 0);
    annotate(&store, imported.meta.id, 1);
    let destination = root.path().join("full.html");
    let mut request = payload(imported.meta.id, &destination);
    request.spec.sort_key = Some("c000001".into());
    request.spec.sort_direction = Some("desc".into());
    let result = build_report(&store, request).unwrap();
    assert_eq!(result.flagged_in_matches, 2);
    let html = fs::read_to_string(&destination).unwrap();
    let annotated = html
        .split("<section class=\"annotated\">")
        .nth(1)
        .unwrap()
        .split("</section>")
        .next()
        .unwrap();
    assert_eq!(annotated.matches("雪😀").count(), 300);
    assert!(annotated.contains(
        "&lt;CommandLine&gt;whoami &amp; &quot;test&quot;&lt;/CommandLine&gt;END_OF_FIELD  line&#13;\n\tend  </td>"
    ));
    let style = html
        .split("<style>")
        .nth(1)
        .unwrap()
        .split("</style>")
        .next()
        .unwrap();
    for selector in [".annotated td", ".stats td", ".filter p"] {
        assert!(
            style.split('}').any(|rule| {
                let Some((selectors, properties)) = rule.split_once('{') else {
                    return false;
                };
                selectors.split(',').any(|item| item.trim() == selector)
                    && properties.contains("white-space:pre-wrap")
            }),
            "{selector} collapses source whitespace"
        );
    }
    assert!(annotated.contains("Evidence &lt;alice@example.org&gt;"));
    assert!(annotated.find("second-row").unwrap() < annotated.find("雪😀").unwrap());
    assert!(!annotated.contains("<CommandLine>"));
    assert_eq!(fs::read(source).unwrap(), original);
}
