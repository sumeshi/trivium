use super::*;

fn fixture_cases() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/view_conditions.json"
    ))
    .unwrap()
}

fn fixture_root(case: &mut Value) -> Value {
    let mut root = serde_json::json!({"type":"group","id":"root","kind":"and","collapsed":false});
    root.as_object_mut()
        .unwrap()
        .append(case.as_object_mut().unwrap());
    root
}

#[test]
fn saved_conditions_match_the_editor() {
    for mut case in fixture_cases() {
        let expected = case.as_object_mut().unwrap().remove("valid").unwrap();
        let root = fixture_root(&mut case);
        assert_eq!(
            expected,
            valid_editor_node(
                &mut root.clone(),
                &mut HashSet::new(),
                &HashSet::from(["c000001"])
            ),
            "{root}"
        );
    }
}

#[test]
fn saved_conditions_preserve_editor_fields_through_validation() {
    let columns = vec![ColumnMeta {
        id: "c000001".into(),
        label: "c000001".into(),
        source: "c000001".into(),
        source_position: None,
        source_occurrence: None,
        origin: None,
        alias: None,
        order: 0,
    }];
    for mut case in fixture_cases() {
        let valid = case
            .as_object_mut()
            .unwrap()
            .remove("valid")
            .unwrap()
            .as_bool()
            .unwrap();
        let root = fixture_root(&mut case);
        let mut state: ViewState = serde_json::from_value(
            serde_json::json!({"version": VIEW_STATE_VERSION, "condition": root}),
        )
        .unwrap();
        let accepted = validate_view(&mut state, &columns).is_ok();
        assert_eq!(accepted, valid, "{root}");
        if !valid {
            continue;
        }
        let saved = serde_json::to_value(&state).unwrap();
        assert_eq!(
            saved["condition"], root,
            "round trip preserves every editor field: {root}"
        );
    }
}
