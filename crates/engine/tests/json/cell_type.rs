use crate::common;

#[test]
fn projected_types_distinguish_numeric_object_keys_from_array_indices() {
    let (root, store) = common::workspace();
    let path = root.path().join("fields.jsonl");
    std::fs::write(
        &path,
        r#"{"a/b~":{"0":"host"},"":{"~1":null}}
{"a/b~":["host"],"":{"~1":"value"}}
"#,
    )
    .unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    let rows = common::rows(&store, id);
    let field = &ids["/a~1b~0/0"];
    let escaped = &ids["//~01"];
    assert_eq!(common::cell_text(&rows[0], field), Some("host"));
    assert_eq!(rows[1].cells[field].kind, "missing");
    assert_eq!(rows[0].cells[escaped].kind, "null");
    assert_eq!(common::cell_text(&rows[1], escaped), Some("value"));
}
