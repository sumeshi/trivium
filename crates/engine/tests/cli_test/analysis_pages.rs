use super::{column, fs, json, Session, Value};

fn ids(page: &Value) -> Vec<u64> {
    page["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["row_index"].as_u64().unwrap())
        .collect()
}

#[test]
fn analysis_pages_preserve_source_ids_annotations_and_projected_json_kinds() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.jsonl");
    fs::write(
        &source,
        concat!(
            r#"{"time":"2025-01-01T00:00:03Z","key":"a","value":1}"#,
            "\n",
            r#"{"time":"2025-01-01T00:00:01Z","key":"a","value":null}"#,
            "\n",
            r#"{"time":"2025-01-01T00:00:02Z","key":"a"}"#,
            "\n",
            r#"{"time":"2025-01-01T00:00:01Z","key":"b","value":"1"}"#,
            "\n",
        ),
    )
    .unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let imported = cli.call("import", json!({"path":source}));
    let id = &imported["meta"]["id"];
    let loaded = cli.call("load", json!({"projectId":id}));
    let key = column(&loaded, "/key");
    let value = column(&loaded, "/value");
    let time = column(&loaded, "/time");
    cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":2,"memo":"review","tags":["kept"]}),
    );

    let mut dupes = json!({"projectId":id,"columns":[key,key],"mode":"duplicates","pageColumns":[value],"offset":1,"limit":2});
    let page = cli.call("dupes", dupes.clone());
    assert_eq!(page["total"], 3);
    assert_eq!(page["offset"], 1);
    assert_eq!(ids(&page), [1, 2]);
    assert_eq!(page["rows"][0]["cells"].as_object().unwrap().len(), 1);
    assert_eq!(page["rows"][0]["cells"][&value]["kind"], "null");
    assert_eq!(page["rows"][1]["cells"][&value]["kind"], "missing");
    assert_eq!(page["rows"][1]["memo"], "review");

    let mut surround = json!({"projectId":id,"column":time,"rowIndex":2,"mode":"window","count":1});
    let all = cli.call("surround", surround.clone());
    assert_eq!(all["offset"], 0);
    assert_eq!(all["total"], 4);
    assert_eq!(ids(&all), [1, 3, 2, 0]);
    assert_eq!(all["rows"][1]["cells"][&value]["kind"], "string");
    cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":2,"memo":"revised","tags":["kept"]}),
    );
    surround["offset"] = json!(2);
    surround["limit"] = json!(0);
    surround["pageColumns"] = json!([]);
    let empty = cli.call("surround", surround.clone());
    assert_eq!(empty, json!({"rows":[],"offset":2,"total":4}));
    surround["limit"] = json!(1);
    let page = cli.call("surround", surround.clone());
    assert_eq!(page["total"], 4);
    assert_eq!(ids(&page), [2]);
    assert_eq!(page["rows"][0]["cells"], json!({}));
    assert_eq!(page["rows"][0]["tags"], json!(["kept"]));
    assert_eq!(page["rows"][0]["memo"], "revised");
    surround["offset"] = json!(99);
    assert_eq!(
        cli.call("surround", surround.clone()),
        json!({"rows":[],"offset":99,"total":4})
    );

    dupes["pageColumns"] = json!([value, value]);
    assert!(cli.request("dupes", dupes)["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Duplicate page column"));
    surround["pageColumns"] = json!(["__trivium_source_record"]);
    assert!(cli.request("surround", surround)["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Unknown page column"));
    cli.finish();
}

#[test]
fn row_methods_share_defaults_and_check_the_actual_page_after_projection() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("many.csv");
    let mut data = "time,key,a,b,c,d,e,f,g\n".to_owned();
    for i in 0..10_002 {
        data.push_str(&format!(
            "2025-01-01T00:00:0{}Z,same,{i},b,c,d,e,f,g\n",
            i % 2
        ));
    }
    fs::write(&source, data).unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let imported = cli.call("import", json!({"path":source}));
    let id = &imported["meta"]["id"];
    let loaded = cli.call("load", json!({"projectId":id}));
    let key = column(&loaded, "key");
    let time = column(&loaded, "time");
    let mut dupes = json!({"projectId":id,"columns":[key],"mode":"duplicates"});
    let mut surround =
        json!({"projectId":id,"column":time,"rowIndex":0,"mode":"neighbors","count":u64::MAX});
    for (method, mut params) in [
        ("query", json!({"projectId": id})),
        ("query", json!({"projectId": id, "search": "same"})),
        ("dupes", dupes.clone()),
        ("surround", surround.clone()),
    ] {
        let first = cli.call(method, params.clone());
        assert_eq!(ids(&first).len(), 250);
        params["limit"] = json!(10_002);
        let response = cli.request(method, params.clone());
        assert_eq!(response["error"]["code"], "invalid_input");
        assert!(response["error"]["message"]
            .as_str()
            .unwrap()
            .contains("offset and limit"));
        params["offset"] = json!(10_000);
        let last = cli.call(method, params);
        assert_eq!(ids(&last).len(), 2);
        assert_eq!(last["offset"], 10_000);
    }

    dupes["limit"] = json!(10_002);
    dupes["pageColumns"] = json!([]);
    let projected = cli.call("dupes", dupes);
    assert_eq!(projected["total"], 10_002);
    assert_eq!(projected["rows"].as_array().unwrap().len(), 10_002);
    surround["offset"] = json!(5000);
    surround["limit"] = json!(3);
    let page = cli.call("surround", surround);
    assert_eq!(page["total"], 10_002);
    assert_eq!(ids(&page), [10_000, 1, 3]);
    assert_eq!(page["rows"][0]["cells"][&key]["text"], "same");
    cli.finish();
}
