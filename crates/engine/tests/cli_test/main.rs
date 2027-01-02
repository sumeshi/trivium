//! Exercise the shipped binary over real OS pipes, including a new process
//! reopening the same workspace. No mocked IPC or alternate business logic.
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use serde_json::{json, Value};
use trivium_engine::version::CURRENT;
use uuid::Uuid;

mod analysis_pages;

struct Session {
    child: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
    id: u64,
}

impl Session {
    fn start(workspace: &Path) -> Self {
        Self::start_with(workspace, None)
    }

    fn start_with(workspace: &Path, cwd: Option<&Path>) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_trivium-cli"));
        command
            .arg("--workspace")
            .arg(workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        if let Some(cwd) = cwd {
            command.current_dir(cwd);
        }
        let mut child = command.spawn().unwrap();
        Self {
            input: child.stdin.take(),
            output: BufReader::new(child.stdout.take().unwrap()),
            child,
            id: 0,
        }
    }

    fn raw(&mut self, bytes: &[u8]) -> Value {
        let input = self.input.as_mut().unwrap();
        input.write_all(bytes).unwrap();
        input.flush().unwrap();
        self.receive()
    }

    fn receive(&mut self) -> Value {
        let mut line = String::new();
        assert!(
            self.output.read_line(&mut line).unwrap() > 0,
            "CLI exited without a response"
        );
        serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("stdout is not JSON protocol: {line:?}: {error}"))
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.id += 1;
        let mut request = serde_json::to_vec(
            &json!({"version":CURRENT,"id":self.id,"method":method,"params":params}),
        )
        .unwrap();
        request.push(b'\n');
        let response = self.raw(&request);
        assert_eq!(response["version"], CURRENT);
        assert_eq!(response["id"], self.id);
        response
    }

    fn call(&mut self, method: &str, params: Value) -> Value {
        let mut response = self.request(method, params);
        assert_eq!(response["ok"], true, "{response}");
        response["result"].take()
    }

    fn finish(mut self) {
        drop(self.input.take());
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn columns(loaded: &Value) -> &[Value] {
    loaded["project"]["meta"]["columns"].as_array().unwrap()
}

fn column(loaded: &Value, source: &str) -> String {
    columns(loaded)
        .iter()
        .find(|column| column["source"] == source)
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string()
}

#[test]
fn diff_csv_reserves_columns_for_its_result_metadata() {
    use trivium_engine::import::csv::MAX_CSV_COLUMNS;

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("wide.csv");
    let path = root.path().join("diff.csv");
    let mut source_writer = csv::Writer::from_path(&source).unwrap();
    source_writer
        .write_record((0..MAX_CSV_COLUMNS).map(|index| format!("key_{index}")))
        .unwrap();
    source_writer
        .write_record(std::iter::repeat_n("value", MAX_CSV_COLUMNS))
        .unwrap();
    source_writer.flush().unwrap();
    drop(source_writer);

    let mut cli = Session::start(&root.path().join("workspace"));
    let imported = cli.call("import", json!({"path":source}));
    let id = &imported["meta"]["id"];
    let loaded = cli.call("load", json!({"projectId":id}));
    let keys: Vec<_> = columns(&loaded)
        .iter()
        .map(|column| column["id"].as_str().unwrap())
        .collect();
    assert_eq!(keys.len(), MAX_CSV_COLUMNS);

    let mut params = json!({"projectIdA":id,"projectIdB":id,"keyColumns":keys});
    assert_eq!(cli.call("diff", params.clone())["status_counts"]["same"], 1);

    let max_keys = MAX_CSV_COLUMNS - 3;
    params["destination"] = json!(path);
    params["allowOverwrite"] = json!(true);
    let mut aliased_keys = keys[..max_keys].to_vec();
    let alias = format!(" {} ", keys[0].to_ascii_uppercase());
    aliased_keys.push(&alias);
    params["keyColumns"] = json!(aliased_keys);
    let diff = cli.call("diff", params.clone());
    assert_eq!(diff["status_counts"]["same"], 1);
    assert_eq!(
        diff["entries"][0]["key"].as_object().unwrap().len(),
        max_keys
    );
    let exported = cli.call("import", json!({"path":path}));
    assert_eq!(
        exported["meta"]["columns"].as_array().unwrap().len(),
        MAX_CSV_COLUMNS
    );
    let published = fs::read(&path).unwrap();

    params["keyColumns"] = json!(&keys[..max_keys + 1]);
    let rejected = cli.raw(
        format!(
            "{}\n",
            json!({"version":CURRENT,"method":"diff","params":params})
        )
        .as_bytes(),
    );
    assert_eq!(rejected["error"]["code"], "invalid_input");
    assert!(rejected["error"]["message"]
        .as_str()
        .unwrap()
        .contains(&format!("at most {max_keys} key columns")));
    assert_eq!(fs::read(&path).unwrap(), published);
    cli.finish();
}

#[test]
fn oversized_diff_csv_record_preserves_existing_destination() {
    let root = tempfile::tempdir().unwrap();
    let source_a = root.path().join("a.csv");
    let source_b = root.path().join("b.csv");
    let destination = root.path().join("diff.csv");
    let existing = b"existing diff output";
    fs::write(&destination, existing).unwrap();
    fs::write(&source_b, b"key\nshort\n").unwrap();

    // The key alone meets the decoded CSV import limit. The three Diff result
    // fields and delimiters make the generated record exceed it.
    let mut file = fs::File::create(&source_a).unwrap();
    file.write_all(b"key\n").unwrap();
    let block = vec![b'x'; 1024 * 1024];
    for _ in 0..64 {
        file.write_all(&block).unwrap();
    }
    file.write_all(b"\n").unwrap();
    drop(file);

    let mut cli = Session::start(&root.path().join("workspace"));
    let a = cli.call("import", json!({"path":source_a}));
    assert_eq!(a["meta"]["total_records"], 1);
    let b = cli.call("import", json!({"path":source_b}));
    let request = json!({"version":CURRENT,"method":"diff","params":{
        "projectIdA": a["meta"]["id"],
        "projectIdB": b["meta"]["id"],
        "keyColumns": [a["meta"]["columns"][0]["id"]],
        "destination": destination,
        "allowOverwrite": true,
    }});
    let rejected = cli.raw(format!("{request}\n").as_bytes());
    assert_eq!(rejected["error"]["code"], "invalid_input");
    assert!(rejected["error"]["message"]
        .as_str()
        .unwrap()
        .contains("67108864-byte import limit"));
    assert_eq!(fs::read(&destination).unwrap(), existing);
    assert!(fs::read_dir(root.path()).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".trivium-export-")));
    cli.finish();
}

#[test]
fn import_query_annotations_bulk_export_view_and_reopen_use_the_real_engine() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.jsonl");
    fs::write(&source, "{\"name\":\"alpha\",\"number\":9007199254740993,\"time\":\"2026-11-08T01:02:03.000000001+09:00\"}\n{\"name\":\"beta\",\"number\":9007199254740992}\n{\"name\":null}\n{}\n{\"name\":\"\"}\n").unwrap();
    let workspace = root.path().join("workspace");
    let mut cli = Session::start(&workspace);
    let hello = cli.call("hello", json!({}));
    assert_eq!(hello["engineVersion"], CURRENT);
    assert!(hello["methods"]
        .as_array()
        .unwrap()
        .contains(&json!("bulk_apply")));
    assert!(!hello["methods"]
        .as_array()
        .unwrap()
        .contains(&json!("set_hidden_columns")));
    assert!(!hello["methods"]
        .as_array()
        .unwrap()
        .contains(&json!("report")));
    assert_eq!(cli.call("list", json!({})), json!([]));
    let imported = cli.call("import", json!({"path":source}));
    let id = imported["meta"]["id"].as_str().unwrap().to_string();
    let loaded = cli.call("load", json!({"projectId":id}));
    assert!(loaded.get("columns_meta").is_none());
    assert_eq!(columns(&loaded).len(), 3);
    let name = column(&loaded, "/name");
    let number = column(&loaded, "/number");
    let time = column(&loaded, "/time");
    let condition = json!({"column":number,"op":"eq","values":["9007199254740993"]});
    let query = cli.call("query", json!({"projectId":id,"condition":condition}));
    assert_eq!(query["total_filtered_rows"], 1);
    assert_eq!(query["rows"][0]["row_index"], 0);
    assert_eq!(
        query["rows"][0]["cells"][&number]["text"],
        "9007199254740993"
    );
    let location = cli.call(
        "locate",
        json!({"projectId":id,"rowIndex":0,"condition":condition}),
    );
    assert_eq!(location["position"], 0);
    let cell = cli.call("cell", json!({"projectId":id,"rowIndex":0,"columnId":time}));
    assert_eq!(cell["text"], "2026-11-08T01:02:03.000000001+09:00");
    let updated = cli.call("update_flag", json!({"projectId":id,"row_index":0,"flag":"critical","memo":"reviewed","tags":["manual"],"bookmarked":true}));
    assert_eq!(updated["entry"]["flag"], "critical");
    assert_eq!(updated["flaggedRecords"], 1);
    assert_eq!(updated["change"]["flag"], "critical");
    let stats = cli.call(
        "stats",
        json!({"projectId":id,"column":number,"flagFilter":"critical"}),
    );
    assert_eq!(stats["unique"], 1);
    assert_eq!(stats["missing"], 0);
    let grouping = cli.call(
        "group_tree",
        json!({"projectId":id,"groupColumns":[name],"flagFilter":"critical","timeColumn":time}),
    );
    assert_eq!(grouping["total"], 1);
    assert_eq!(grouping["nodes"][0]["label"], "alpha");
    assert!(grouping["nodes"][0].get("value").is_none());
    let observed = json!({"timestamp":"2026-11-07T16:02:03.000000001Z","rowIndex":0});
    assert_eq!(grouping["nodes"][0]["first"], observed);
    assert_eq!(grouping["nodes"][0]["last"], observed);
    let histogram = cli.call(
        "histogram",
        json!({"projectId":id,"column":number,"flagFilter":"critical","buckets":4}),
    );
    assert_eq!(
        histogram["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| bucket["count"].as_u64().unwrap())
            .sum::<u64>(),
        1
    );
    assert_eq!(
        histogram["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| bucket["flags"]["critical"].as_u64().unwrap())
            .sum::<u64>(),
        1
    );
    let analysis = cli.call(
        "time_analysis",
        json!({"projectId":id,"column":time,"flagFilter":"critical"}),
    );
    assert_eq!(analysis["column"], time);
    assert_eq!(analysis["gaps"], json!([]));
    let surrounding = cli.call(
        "surround",
        json!({"projectId":id,"rowIndex":0,"column":time,"mode":"neighbors","count":1}),
    );
    assert_eq!(surrounding["rows"][0]["row_index"], 0);
    let unique = cli.call(
        "dupes",
        json!({"projectId":id,"columns":[number],"mode":"unique"}),
    );
    assert_eq!(unique["rows"].as_array().unwrap().len(), 2);
    let diff = cli.call(
        "diff",
        json!({"projectIdA":id,"projectIdB":id,"keyColumns":[name]}),
    );
    assert!(diff["status_counts"]["same"].as_u64().unwrap() > 0);
    let mut bulk =
        json!({"projectId":id,"target":"selection","rowIndices":[1],"flag":"suspicious"});
    let preview = cli.call("bulk_preview", bulk.clone());
    assert_eq!(preview["count"], 1);
    let same_flag = cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"flag":"critical"}),
    );
    assert_eq!(same_flag["entry"], updated["entry"]);
    assert_eq!(same_flag["revision"], updated["revision"]);
    assert_eq!(same_flag["flaggedRecords"], updated["flaggedRecords"]);
    assert_eq!(same_flag["change"], Value::Null);
    let already_clear = cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":1,"flag":"","memo":null}),
    );
    assert!(already_clear["entry"].is_null());
    assert_eq!(already_clear["revision"], updated["revision"]);
    assert_eq!(already_clear["flaggedRecords"], 1);
    bulk["previewToken"] = preview["previewToken"].clone();
    assert_eq!(cli.call("bulk_apply", bulk)["updated"], 1);
    assert_eq!(cli.call("bulk_undo", json!({"projectId":id}))["updated"], 1);
    let no_undo = cli.request("bulk_undo", json!({"projectId":id}));
    assert_eq!(no_undo["ok"], false);
    assert_eq!(no_undo["error"]["code"], "invalid_input");
    assert_eq!(no_undo["error"]["message"], "No bulk operation to undo.");
    let retagged = cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"add_tags":["incident"],"remove_tags":["manual"]}),
    );
    assert_eq!(retagged["entry"]["tags"], json!(["incident"]));
    assert_eq!(retagged["flaggedRecords"], 1);
    cli.call(
        "save_view",
        json!({"projectId":id,"state":{"search":"alpha","logicalRow":2,"hiddenColumns":[number]}}),
    );
    let saved_view = cli.call("load_view", json!({"projectId":id}));
    assert_eq!(saved_view["status"], "ok");
    assert_eq!(saved_view["state"]["search"], "alpha");
    assert_eq!(saved_view["state"]["flagFilter"], "all");
    assert_eq!(saved_view["state"]["condition"], Value::Null);
    assert_eq!(saved_view["state"]["hiddenColumns"], json!([number]));
    let all_columns = cli.call("query", json!({"projectId":id,"condition":condition}));
    assert!(all_columns["rows"][0]["cells"].get(&number).is_some());
    let hidden = cli.call(
        "query",
        json!({"projectId":id,"condition":condition,"pageColumns":[name,time]}),
    );
    assert!(hidden["rows"][0]["cells"].get(&number).is_none());
    assert_eq!(
        hidden["total_filtered_rows"], 1,
        "hidden columns changed query membership"
    );
    let no_columns = cli.call("query", json!({"projectId":id,"pageColumns":[],"limit":1}));
    assert_eq!(no_columns["rows"][0]["cells"], json!({}));
    assert_eq!(no_columns["total_filtered_rows"], 5);
    let typo =
        json!({"version":CURRENT,"method":"query","params":{"projectId":id,"serach":"alpha"}});
    let rejected = cli.raw(format!("{typo}\n").as_bytes());
    assert_eq!(rejected["error"]["code"], "invalid_params");
    assert!(rejected["error"]["message"]
        .as_str()
        .unwrap()
        .contains("serach"));
    let exported = root.path().join("selected.csv");
    assert_eq!(cli.call("export", json!({"projectId":id,"destination":exported,"scope":"selected","rowIndices":[0],"columns":[name,number,time]}))["rows"], 1);
    let mut csv = csv::Reader::from_path(exported).unwrap();
    let header = csv.headers().unwrap().clone();
    let row = csv.records().next().unwrap().unwrap();
    let number_index = header.iter().position(|name| name == "number").unwrap();
    assert_eq!(&row[number_index], "9007199254740993");
    cli.finish();

    let mut reopened = Session::start(&workspace);
    assert_eq!(
        reopened.call("list", json!({})).as_array().unwrap().len(),
        1
    );
    let flags = reopened.call("query", json!({"projectId":id,"flagFilter":"critical"}));
    assert_eq!(flags["rows"][0]["memo"], "reviewed");
    assert_eq!(flags["annotated_total"], 1);
    assert_eq!(
        reopened.call("load_view", json!({"projectId":id}))["state"]["logicalRow"],
        2
    );
    let empty = reopened.call(
        "query",
        json!({"projectId":id,"condition":{"column":name,"op":"eq","values":[""]}}),
    );
    assert_eq!(
        empty["total_filtered_rows"], 1,
        "null/missing became an empty string"
    );
    assert_eq!(empty["rows"][0]["row_index"], 4);
    reopened.finish();
    root.close().unwrap();
}

#[test]
fn internal_tag_scopes_are_rejected_at_the_json_boundary_without_stale_cached_membership() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.jsonl");
    fs::write(
        &source,
        "{\"message\":\"alpha\"}\n{\"message\":\"literal @tag:triage\"}\n{\"message\":\"nul\\u0000value\"}\n",
    )
    .unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path":source}))["meta"]["id"].clone();
    cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"tags":["triage"]}),
    );
    for expected_row in [0, 1] {
        for search in ["\0trivium-tag:triage", "\0trivium-any-tag:*"] {
            for (method, params) in [
                ("query", json!({"projectId":id,"search":search})),
                (
                    "locate",
                    json!({"projectId":id,"search":search,"rowIndex":0}),
                ),
            ] {
                let mut request = serde_json::to_vec(&json!({
                    "version":CURRENT,"id":"reserved-scope", "method":method, "params":params
                }))
                .unwrap();
                assert!(request.windows(6).any(|bytes| bytes == b"\\u0000"));
                request.push(b'\n');
                let rejected = cli.raw(&request);
                assert_eq!(rejected["id"], "reserved-scope");
                assert_eq!(rejected["ok"], false, "{rejected}");
                assert_eq!(rejected["error"]["code"], "invalid_input");
                assert!(rejected["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("reserved"));
            }
        }
        let valid = cli.call("query", json!({"projectId":id,"search":"@tag:triage"}));
        assert_eq!(valid["total_filtered_rows"], 1);
        assert_eq!(valid["rows"][0]["row_index"], expected_row);
        if expected_row == 0 {
            cli.call(
                "update_flag",
                json!({"projectId":id,"row_index":0,"tags":[]}),
            );
            cli.call(
                "update_flag",
                json!({"projectId":id,"row_index":1,"tags":["triage"]}),
            );
        }
    }
    for (search, row) in [("\"@tag:triage\"", 1), ("nul\0value", 2)] {
        let valid = cli.call("query", json!({"projectId":id,"search":search}));
        assert_eq!(valid["total_filtered_rows"], 1);
        assert_eq!(valid["rows"][0]["row_index"], row);
    }
    cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":2,"tags":["nul\0tag"]}),
    );
    let nul_tag = cli.call("query", json!({"projectId":id,"search":"@tag:nul\0tag"}));
    assert_eq!(nul_tag["total_filtered_rows"], 1);
    assert_eq!(nul_tag["rows"][0]["row_index"], 2);
    cli.finish();
    root.close().unwrap();
}

#[test]
fn import_options_reject_unknown_keys_and_positional_arrays_before_reading_rows() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("no-header.csv");
    fs::write(&path, "alice;one\nbob;two\n").unwrap();
    let mut cli = Session::start(&root.path().join("cases"));
    for method in ["preview_import", "import"] {
        for invalid in [
            json!({"has_headers":false}),
            json!({"delimiter":";"}),
            json!({"restore_annotations":true}),
            json!(["auto", false, true]),
        ] {
            let reply = cli.request(method, json!({"path":path,"importOptions":invalid}));
            assert_eq!(reply["error"]["code"], "invalid_params", "{reply}");
        }
    }
    assert_eq!(cli.call("list", json!({})), json!([]));
    let valid = json!({"path":path,"delimiter":";","importOptions":{"hasHeaders":false}});
    assert_eq!(
        cli.call("preview_import", valid.clone())["rows"][0],
        json!(["alice", "one"])
    );
    assert_eq!(cli.call("import", valid)["meta"]["total_records"], 2);
    cli.finish();
}

#[test]
fn cli_rejects_malformed_nested_options_and_preserves_saved_views() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("data.csv");
    fs::write(&path, "v,id\nx,1\ny,2\n").unwrap();
    let mut cli = Session::start(&root.path().join("cases"));
    let id = &cli.call("import", json!({"path":path}))["meta"]["id"];
    cli.call(
        "save_view",
        json!({"projectId":id,"state":{
            "search":"x","hiddenColumns":["c000001"]
        }}),
    );
    let saved = cli.call("load_view", json!({"projectId":id}));
    for state in [
        json!([1]),
        json!({"serach":"x"}),
        json!({"condition":["and",[]]}),
        json!({"condition":{"type":"group","kind":"and","id":"root","collapsed":false,
            "children":[],"snippets":[["bad"]]}}),
        json!({"groupPanel":[]}),
    ] {
        let reply = cli.request("save_view", json!({"projectId":id,"state":state}));
        assert_eq!(reply["error"]["code"], "invalid_params", "{reply}");
    }
    for state in [
        json!({"searchColumns":["unknown"]}),
        json!({"hiddenColumns":["c000003"]}),
        json!({"columnOrder":["c000003"]}),
        json!({"columnWidths":{"c000003":120}}),
        json!({"columnFormats":{"c000003":"iso"}}),
        json!({"frozenThrough":"c000003"}),
        json!({"condition":{"type":"group","kind":"and","id":"root","collapsed":false,
            "children":[{"type":"condition","id":"bad","column":"c000003","op":"eq","value":"x","negated":false}]}}),
        json!({"condition":{"type":"group","kind":"and","id":"root","collapsed":false,
            "children":[{"type":"condition","id":"bad","column":"c000001","op":"unknown","value":"x","negated":false}]}}),
    ] {
        let reply = cli.request("save_view", json!({"projectId":id,"state":state}));
        assert_eq!(reply["ok"], false, "{reply}");
    }
    for invalid in [
        Value::Null,
        json!(["x"]),
        json!({"label":"x","children":[]}),
        json!({"label":"x","value":"x"}),
        json!({"label":"x","valueKind":"null"}),
        json!({"label":"","valueKind":"missing"}),
        json!({"label":"x","quoted":true}),
        json!({"label":"x","range":{"start":"","end":"x"}}),
        json!({"label":"","valueKind":"null","range":{"start":"a","end":"b"}}),
    ] {
        let group = json!({"open":true,"columns":["c000001"],"granularities":{},
            "sortBy":"count","sortDirection":"desc",
            "filter":{"ids":["x"],"selection":{"columns":["c000001"],"path":[invalid]}}});
        let reply = cli.request(
            "save_view",
            json!({"projectId":id,"state":{"groupPanel":group}}),
        );
        assert_eq!(reply["ok"], false, "{invalid}: {reply}");
    }
    for (field, value) in [
        ("columns", json!(["c000003"])),
        ("timeColumn", json!("c000003")),
        ("granularities", json!({"c000003":"exact"})),
        (
            "filter",
            json!({"ids":["x"],"selection":{"columns":["c000003"],
                "path":[{"label":"x"}]}}),
        ),
    ] {
        let mut group = json!({"open":true,"columns":["c000001"],"granularities":{},
            "sortBy":"count","sortDirection":"desc","filter":null});
        group[field] = value;
        let reply = cli.request(
            "save_view",
            json!({"projectId":id,"state":{"groupPanel":group}}),
        );
        assert_eq!(reply["ok"], false, "{reply}");
    }
    let invalid = cli.request(
        "save_view",
        json!({"projectId":id,"state":{
            "flagFilter":""
        }}),
    );
    assert_eq!(invalid["error"]["code"], "invalid_input", "{invalid}");
    assert_eq!(cli.call("load_view", json!({"projectId":id})), saved);
    for condition in [
        json!(["and", []]),
        json!({"kind":"and","children":[["c000001","eq",["x"]]]}),
        json!({"columns":["c000001"],"format":[1,"x","X","x"]}),
        json!({"columns":["c000001"],"format":{
            "id":"x","name":"X","pattern":"x","examples":[["x",["x"]]]
        }}),
    ] {
        for method in ["query", "bulk_preview"] {
            let mut params = json!({"projectId":id,"condition":condition});
            if method == "bulk_preview" {
                params["target"] = json!("filtered");
                params["flag"] = json!("critical");
            }
            let reply = cli.request(method, params);
            assert_eq!(reply["error"]["code"], "invalid_params", "{reply}");
        }
    }
    for range in [json!(["1", "2"]), json!({"min":"1","max":"2","typo":"3"})] {
        let reply = cli.request(
            "histogram",
            json!({"projectId":id,"column":"c000002","range":range}),
        );
        assert_eq!(reply["error"]["code"], "invalid_params", "{reply}");
    }
    let valid_snippet = cli.request(
        "save_view",
        json!({"projectId":id,"state":{"condition":{
            "type":"group","kind":"and","id":"root","collapsed":false,"children":[],
            "snippets":[{"id":"s1","format":{
                "id":"x","name":"X","pattern":"x",
                "examples":[{"text":"x","values":["x"]}]
            }}]
        }}}),
    );
    assert_eq!(valid_snippet["ok"], true, "{valid_snippet}");
    cli.finish();
}

#[test]
fn protocol_errors_are_structured_and_do_not_desynchronize_following_requests() {
    let root = tempfile::tempdir().unwrap();
    let missing = Command::new(env!("CARGO_BIN_EXE_trivium-cli"))
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(2));
    assert!(missing.stdout.is_empty());
    assert!(String::from_utf8(missing.stderr)
        .unwrap()
        .contains("--workspace"));
    let mut cli = Session::start(&root.path().join("workspace"));
    for (request, code, id) in [
        ("broken\n", "invalid_json", Value::Null),
        ("[7]\n", "invalid_request", Value::Null),
        ("{\"id\":null,\"id\":1}\n", "invalid_request", Value::Null),
        ("[1,7,\"hello\",{}]\n", "invalid_request", Value::Null),
        (
            "{\"id\":7,\"method\":\"hello\",\"method\":\"list\"}\n",
            "invalid_request",
            json!(7),
        ),
        (
            "{\"id\":11,\"id\":12,\"method\":\"hello\"}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":8,\"method\":\"hello\",\"params\":{},\"params\":{}}\n",
            "invalid_request",
            json!(8),
        ),
        (
            "{\"id\":9,\"method\":\"hello\",\"params\":{\"search\":\"alpha\",\"search\":\"beta\"}}\n",
            "invalid_params",
            json!(9),
        ),
        (
            "{\"id\":10,\"method\":\"hello\",\"params\":{\"nested\":[{\"key\":1,\"key\":2}]}}\n",
            "invalid_params",
            json!(10),
        ),
        (
            "{\"id\":1,\"method\":\"list\"}\n",
            "unsupported_version",
            json!(1),
        ),
        (
            "{\"id\":\"unknown_hello_param\",\"method\":\"hello\",\"params\":{\"search\":\"x\"}}\n",
            "invalid_params",
            json!("unknown_hello_param"),
        ),
        (
            "{\"id\":2,\"version\":2,\"method\":\"hello\"}\n",
            "unsupported_version",
            json!(2),
        ),
        (
            "{\"id\":4,\"method\":\"hello\",\"params\":[]}\n",
            "invalid_params",
            json!(4),
        ),
        (
            "{\"id\":[],\"method\":\"hello\"}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":[],\"version\":2,\"method\":\"hello\"}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":{},\"method\":\"hello\",\"params\":[]}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":true,\"version\":2,\"method\":\"hello\",\"params\":[]}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":[],\"version\":\"2\",\"method\":\"hello\"}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":[],\"method\":\"hello\",\"extra\":true}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":{\"$serde_json::private::Number\":\"23\"},\"method\":\"hello\"}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"id\":{\"$serde_json::private::RawValue\":\"42\"},\"extra\":true}\n",
            "invalid_request",
            Value::Null,
        ),
        (
            "{\"version\":{\"$serde_json::private::RawValue\":\"null\"},\"id\":3,\"method\":\"hello\"}\n",
            "invalid_request",
            json!(3),
        ),
    ] {
        let error = cli.raw(request.as_bytes());
        assert_eq!(error["ok"], false);
        assert_eq!(error["id"], id);
        assert_eq!(error["error"]["code"], code);
    }
    let large = cli.raw(b"{\"id\":18446744073709551616,\"method\":\"hello\"}\n");
    assert_eq!(large["id"].to_string(), "18446744073709551616");
    assert_eq!(cli.raw(b"{\"method\":\"hello\"}\n")["version"], CURRENT);
    assert_eq!(
        cli.request("missing", json!({}))["error"]["code"],
        "unknown_method"
    );
    assert_eq!(
        cli.request("query", json!({}))["error"]["code"],
        "invalid_params"
    );
    let mut oversized = vec![b'x'; 8 * 1024 * 1024 + 1];
    oversized.push(b'\n');
    let oversized_response = cli.raw(&oversized);
    assert_eq!(oversized_response["id"], Value::Null);
    assert_eq!(oversized_response["error"]["code"], "request_too_large");
    assert_eq!(cli.call("hello", json!({}))["engineVersion"], CURRENT);
    // A final JSON value without a newline is still processed at EOF.
    cli.input
        .as_mut()
        .unwrap()
        .write_all(b"{\"id\":\"eof\",\"method\":\"hello\"}")
        .unwrap();
    drop(cli.input.take());
    assert_eq!(cli.receive()["id"], "eof");
    cli.finish();
    root.close().unwrap();
}

#[test]
fn option_like_workspace_arguments_fail_before_opening_the_workspace() {
    let root = tempfile::tempdir().unwrap();
    for args in [
        vec!["--workspace", "--help"],
        vec!["--workspace", "-h"],
        vec!["--workspace", "--version"],
        vec!["--workspace", "--workspace", "nested"],
        vec!["--workspace", "-data"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_trivium-cli"))
            .args(&args)
            .current_dir(root.path())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains("--workspace"), "{args:?}: {stderr}");
        assert!(stderr.contains("option"), "{args:?}: {stderr}");
        assert_eq!(
            fs::read_dir(root.path()).unwrap().count(),
            0,
            "{args:?} created files"
        );
    }
    let help = Command::new(env!("CARGO_BIN_EXE_trivium-cli"))
        .arg("--help")
        .output()
        .unwrap();
    assert_eq!(help.status.code(), Some(0));
    assert!(String::from_utf8(help.stdout).unwrap().contains("Usage:"));
    let version = Command::new(env!("CARGO_BIN_EXE_trivium-cli"))
        .arg("--version")
        .output()
        .unwrap();
    assert_eq!(version.status.code(), Some(0));
    assert!(String::from_utf8(version.stdout).unwrap().contains(CURRENT));
    let allowed = Command::new(env!("CARGO_BIN_EXE_trivium-cli"))
        .args(["--workspace", "./--help"])
        .current_dir(root.path())
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        allowed.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&allowed.stderr)
    );
    assert!(root.path().join("--help/projects").is_dir());
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
}

#[test]
fn invalid_annotation_and_query_options_fail_without_changing_the_saved_investigation() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    fs::write(&source, "name\nalpha\nbeta\ngamma\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path":source}))["meta"]["id"].clone();
    let destination = root.path().join("previous.csv");
    fs::write(&destination, b"previous export").unwrap();
    cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"flag":"critical","memo":"saved"}),
    );

    for (method, params, message, code) in [
        (
            "query",
            json!({"projectId":id,"sortDirection":"dsec"}),
            "Invalid sort direction",
            "invalid_input",
        ),
        (
            "export",
            json!({"projectId":id,"destination":destination,"allowOverwrite":true,"scope":"all",
                "sortKey":"c000001","sortDirection":"dsec"}),
            "Invalid sort direction",
            "invalid_input",
        ),
        (
            "query",
            json!({"projectId":id,"sortKey":"c000777"}),
            "Unknown sort column: \"c000777\"",
            "not_found",
        ),
        (
            "locate",
            json!({"projectId":id,"rowIndex":0,"sortKey":"c000777"}),
            "Unknown sort column: \"c000777\"",
            "not_found",
        ),
        (
            "export",
            json!({"projectId":id,"destination":destination,"allowOverwrite":true,"scope":"all",
                "sortKey":"c000777"}),
            "Unknown sort column: \"c000777\"",
            "not_found",
        ),
        (
            "bulk_preview",
            json!({"projectId":id,"target":"filtered","flag":"safe","sortKey":"c000777"}),
            "Unknown sort column: \"c000777\"",
            "not_found",
        ),
        (
            "stats",
            json!({"projectId":id,"column":"c000001","sortKey":"c000777"}),
            "Unknown sort column",
            "not_found",
        ),
        (
            "stats",
            json!({"projectId":id,"column":"c000001","sortDirection":"dsec"}),
            "Invalid sort direction",
            "invalid_input",
        ),
        (
            "diff",
            json!({"projectIdA":id,"projectIdB":id,"keyColumns":["c000001",""],
                "destination":destination,"allowOverwrite":true}),
            "Column IDs must not be empty",
            "invalid_input",
        ),
        (
            "group_tree",
            json!({"projectId":id,"groupColumns":[" \t","c000001"]}),
            "Column IDs must not be empty",
            "invalid_input",
        ),
        (
            "bulk_preview",
            json!({"projectId":id,"target":"all","flag":"safe","expectedResultToken":"stale"}),
            "expectedResultToken",
            "invalid_input",
        ),
        (
            "update_flag",
            json!({"projectId":id,"row_index":0,"flag":"critcal","memo":"wrong"}),
            "Invalid flag value",
            "invalid_input",
        ),
        (
            "bulk_preview",
            json!({"projectId":id,"target":"all","flag":"critcal"}),
            "Invalid flag value",
            "invalid_input",
        ),
        (
            "bulk_apply",
            json!({"projectId":id,"target":"all","flag":"critcal","previewToken":"unused"}),
            "Invalid flag value",
            "invalid_input",
        ),
        (
            "query",
            json!({"projectId":id,"flagFilter":"critcal"}),
            "Invalid flag filter value",
            "invalid_input",
        ),
        (
            "locate",
            json!({"projectId":id,"rowIndex":0,"flagFilter":"critical|future"}),
            "Invalid flag filter value",
            "invalid_input",
        ),
        (
            "bulk_preview",
            json!({"projectId":id,"target":"filtered","flagFilter":"critcal","flag":"safe"}),
            "Invalid flag filter value",
            "invalid_input",
        ),
        (
            "bulk_apply",
            json!({"projectId":id,"target":"filtered","flagFilter":"critcal","flag":"safe","previewToken":"unused"}),
            "Invalid flag filter value",
            "invalid_input",
        ),
    ] {
        let mut request = serde_json::to_vec(
            &json!({"version":CURRENT,"id":"invalid","method":method,"params":params}),
        )
        .unwrap();
        request.push(b'\n');
        let response = cli.raw(&request);
        assert_eq!(response["ok"], false, "{response}");
        assert_eq!(response["error"]["code"], code, "{response}");
        assert!(
            response["error"]["message"]
                .as_str()
                .unwrap()
                .contains(message),
            "{response}"
        );
    }
    let page = cli.call("query", json!({"projectId":id,"flagFilter":"critical"}));
    assert_eq!(fs::read(&destination).unwrap(), b"previous export");
    assert_eq!(page["total_filtered_rows"], 1);
    assert_eq!(page["annotated_total"], 1);
    assert_eq!(page["rows"][0]["row_index"], 0);
    assert_eq!(page["rows"][0]["memo"], "saved");
    let reversed = cli.call(
        "query",
        json!({"projectId":id,"sortKey":"C000001","sortDirection":"desc"}),
    );
    assert_eq!(reversed["rows"][0]["row_index"], 2);
    let unsorted = cli.call(
        "query",
        json!({"projectId":id,"sortKey":" \t","sortDirection":"desc"}),
    );
    assert_eq!(unsorted["rows"][0]["row_index"], 0);
    cli.finish();
    root.close().unwrap();
}

#[test]
fn excessive_histogram_buckets_fail_without_interrupting_following_cli_requests() {
    use trivium_engine::analysis::histogram::{DEFAULT_BUCKETS, MAX_HISTOGRAM_BUCKETS};

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    fs::write(
        &source,
        "number,time\n1,2026-11-18T00:00:00Z\n2,2026-11-18T00:00:01Z\n",
    )
    .unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    let loaded = cli.call("load", json!({"projectId": id}));
    for source_column in ["number", "time"] {
        let column = column(&loaded, source_column);
        let mut request = serde_json::to_vec(&json!({
            "version": CURRENT, "id": "too-many-buckets", "method": "histogram",
            "params": {"projectId": id, "column": column, "buckets": MAX_HISTOGRAM_BUCKETS + 1},
        }))
        .unwrap();
        request.push(b'\n');
        let rejected = cli.raw(&request);
        assert_eq!(rejected["id"], "too-many-buckets");
        assert_eq!(rejected["ok"], false);
        assert_eq!(rejected["error"]["code"], "invalid_input");
        assert!(rejected["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&MAX_HISTOGRAM_BUCKETS.to_string()));

        let invalid = cli.request(
            "histogram",
            json!({"projectId": id, "column": column, "buckets": 0}),
        );
        assert_eq!(invalid["ok"], false);
        assert_eq!(invalid["error"]["code"], "invalid_input");
        assert!(invalid["error"]["message"]
            .as_str()
            .unwrap()
            .contains("at least 1 bucket"));

        let valid = cli.call("histogram", json!({"projectId": id, "column": column}));
        let buckets = valid["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), DEFAULT_BUCKETS);
        assert_eq!(
            buckets
                .iter()
                .map(|bucket| bucket["count"].as_u64().unwrap())
                .sum::<u64>(),
            2
        );
    }
    assert_eq!(
        cli.call("query", json!({"projectId": id}))["total_filtered_rows"],
        2
    );
    cli.finish();
    root.close().unwrap();
}

#[test]
fn analysis_limits_accept_documented_boundaries() {
    use trivium_engine::analysis::histogram::{DEFAULT_BUCKETS, MAX_HISTOGRAM_BUCKETS};
    use trivium_engine::ops::stats::{DEFAULT_RARE_MAX, MIN_RARE_MAX};

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("numbers.csv");
    fs::write(&source, "number\n1\n1\n2\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let imported = cli.call("import", json!({"path": source}));
    let id = &imported["meta"]["id"];
    let loaded = cli.call("load", json!({"projectId": id}));
    let column = column(&loaded, "number");

    let stats = cli.call(
        "stats",
        json!({"projectId": id, "column": column, "rareMax": MIN_RARE_MAX}),
    );
    assert_eq!(stats["rare"], json!([]));
    assert_eq!(stats["top"].as_array().unwrap().len(), 2);
    let default_stats = cli.call("stats", json!({"projectId": id, "column": column}));
    assert_eq!(default_stats["rare"].as_array().unwrap().len(), 1);
    assert_eq!(default_stats["rare"][0]["value"], "2");
    assert_eq!(DEFAULT_RARE_MAX, 1);
    let negative = cli.request(
        "stats",
        json!({"projectId": id, "column": column, "rareMax": -1}),
    );
    assert_eq!(negative["error"]["code"], "invalid_params");

    let max_histogram = cli.call(
        "histogram",
        json!({"projectId": id, "column": column, "buckets": MAX_HISTOGRAM_BUCKETS}),
    );
    assert_eq!(
        max_histogram["buckets"].as_array().unwrap().len(),
        MAX_HISTOGRAM_BUCKETS
    );
    let default_histogram = cli.call("histogram", json!({"projectId": id, "column": column}));
    assert_eq!(
        default_histogram["annotation_snapshot"],
        json!({"revision": 0})
    );
    assert_eq!(
        default_histogram["buckets"].as_array().unwrap().len(),
        DEFAULT_BUCKETS
    );
    let zero_histogram = cli.request(
        "histogram",
        json!({"projectId": id, "column": column, "buckets": 0}),
    );
    assert_eq!(zero_histogram["error"]["code"], "invalid_input");
    cli.finish();
    root.close().unwrap();
}

#[test]
fn group_tree_accepts_the_reviewed_sort_and_rejects_a_changed_order() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(&source, "name\nAlice\nBob\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let imported = cli.call("import", json!({"path": source}));
    let id = &imported["meta"]["id"];
    let loaded = cli.call("load", json!({"projectId": id}));
    let column = column(&loaded, "name");
    let mut params = json!({
        "projectId": id,
        "condition": {"column": column, "op": "ne", "values": [""]},
        "sortKey": column,
        "sortDirection": "desc",
    });
    let query = cli.call("query", params.clone());
    assert_eq!(query["rows"][0]["row_index"], 1);
    let token = query["result_token"].as_str().unwrap();
    params["groupColumns"] = json!([column]);
    params["expectedResultToken"] = json!(token);
    let tree = cli.call("group_tree", params.clone());
    assert_eq!(tree["result_token"], token);
    assert!(tree.get("resultToken").is_none());

    params["sortDirection"] = json!("asc");
    let stale = cli.request("group_tree", params);
    assert_eq!(stale["error"]["code"], "stale_result", "{stale}");
    assert!(stale["error"]["message"]
        .as_str()
        .unwrap()
        .contains("results changed"));
    cli.finish();
    root.close().unwrap();
}

#[test]
fn csv_export_warns_when_json_types_and_absence_are_lost() {
    let root = tempfile::tempdir().unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    for (extension, content) in [
        ("json", r#"[{"value":null},{},{"value":""}]"#),
        ("jsonl", "{\"value\":null}\n{}\n{\"value\":\"\"}\n"),
        ("ndjson", "{\"value\":null}\n{}\n{\"value\":\"\"}\n"),
        ("csv", "value\nfoo\nbar\nbaz\n"),
    ] {
        let source = root.path().join(format!("input.{extension}"));
        fs::write(&source, content).unwrap();
        let imported = cli.call("import", json!({"path":source}));
        let output = root.path().join(format!("{extension}.csv"));
        let response = cli.request(
            "export",
            json!({
                "projectId":imported["meta"]["id"], "destination":output, "includeAnnotations":false
            }),
        );
        assert_eq!(response["ok"], true, "{response}");
        assert!(response["result"].get("warnings").is_none(), "{response}");
        assert_eq!(response["result"]["rows"], 3);
        if extension == "csv" {
            assert!(response.get("warnings").is_none(), "{response}");
        } else {
            let warnings = response["warnings"].as_array().unwrap();
            assert_eq!(warnings.len(), 1, "{response}");
            assert_eq!(warnings[0]["project_id"], Value::Null);
            let warning = warnings[0]["message"].as_str().unwrap();
            assert!(warning.contains("JSON types") && warning.contains("missing fields"));
            let mut csv = csv::Reader::from_path(output).unwrap();
            assert_eq!(
                csv.records()
                    .filter(|row| row.as_ref().unwrap()[0].is_empty())
                    .count(),
                3
            );
        }
    }
    cli.finish();
}

#[test]
fn preview_and_export_warnings_are_top_level_and_export_separates_labels_from_ids() {
    let root = tempfile::tempdir().unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let empty = root.path().join("empty.csv");
    fs::write(&empty, "").unwrap();
    let preview = cli.request("preview_import", json!({"path":empty}));
    assert_eq!(preview["ok"], true, "{preview}");
    assert!(preview["result"].get("warnings").is_none(), "{preview}");
    let warnings = preview["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1, "{preview}");
    assert_eq!(warnings[0]["project_id"], Value::Null);
    assert!(warnings[0]["message"]
        .as_str()
        .unwrap()
        .contains("no readable columns"));

    let source = root.path().join("events.csv");
    fs::write(&source, "user,event\nalice,login\n").unwrap();
    let imported = cli.call("import", json!({"path": source}));
    let id = imported["meta"]["id"].clone();
    let destination = root.path().join("out.csv");
    let exported = cli.request("export", json!({"projectId":id,"destination":destination}));
    assert_eq!(exported["ok"], true, "{exported}");
    assert!(exported["result"].get("warnings").is_none(), "{exported}");
    assert_eq!(
        exported["result"]["columns"],
        json!([
            "trivium-safe",
            "trivium-suspicious",
            "trivium-critical",
            "trivium-memo",
            "trivium-tags-json",
            "trivium-bookmarked",
            "user",
            "event"
        ])
    );
    assert_eq!(
        exported["result"]["columnIds"],
        json!(["c000001", "c000002"])
    );

    let bad_destination = root.path().join("labels.csv");
    let rejected = cli.request(
        "export",
        json!({
            "projectId":id,
            "destination":bad_destination,
            "columns":exported["result"]["columns"],
        }),
    );
    assert_eq!(rejected["ok"], false, "{rejected}");
    assert!(!bad_destination.exists());

    let roundtrip = cli.request(
        "export",
        json!({
            "projectId":id,
            "destination":bad_destination,
            "columns":exported["result"]["columnIds"],
            "includeAnnotations":false,
        }),
    );
    assert_eq!(roundtrip["ok"], true, "{roundtrip}");
    assert_eq!(roundtrip["result"]["columns"], json!(["user", "event"]));
    assert_eq!(
        roundtrip["result"]["columnIds"],
        json!(["c000001", "c000002"])
    );
    cli.finish();
}

#[test]
fn diff_publishes_all_keys_across_large_overlapping_projects() {
    let root = tempfile::tempdir().unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let mut import = |start: u32| {
        let path = root.path().join(format!("{start}.csv"));
        let mut writer = std::io::BufWriter::new(fs::File::create(&path).unwrap());
        writeln!(writer, "key").unwrap();
        for key in start..=start + 50_000 {
            writeln!(writer, "{key}").unwrap();
        }
        drop(writer);
        cli.call("import", json!({"path":path}))["meta"]["id"].clone()
    };
    let (a, b) = (import(0), import(50_000));
    let destination = root.path().join("result.csv");
    fs::write(&destination, "previous").unwrap();
    let result = cli.call(
        "diff",
        json!({
            "projectIdA":a, "projectIdB":b, "keyColumns":["c000001"],
            "destination":destination, "allowOverwrite":true
        }),
    );
    assert_eq!(
        result["status_counts"],
        json!({
            "only_a": 50_000, "only_b": 50_000, "same": 1, "changed": 0
        })
    );
    assert_eq!(result["entries"].as_array().unwrap().len(), 100_001);
    let mut csv = csv::Reader::from_path(destination).unwrap();
    assert_eq!(csv.records().map(Result::unwrap).count(), 100_001);
    cli.finish();
}

#[test]
fn listing_reports_each_unreadable_directory_alongside_healthy_projects() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let source = root.path().join("input.csv");
    fs::write(&source, "value\none\ntwo\n").unwrap();
    let mut cli = Session::start(&workspace);
    let good = cli.call("import", json!({"path": source}));
    let bad = cli.call("import", json!({"path": source}));
    cli.finish();

    let projects = workspace.join("projects");
    let id = bad["meta"]["id"].as_str().unwrap();
    let corrupt = projects.join(id).join("project.sqlite");
    let missing = projects.join(Uuid::new_v4().to_string());
    fs::write(&corrupt, b"invalid database").unwrap();
    fs::create_dir(&missing).unwrap();

    let mut cli = Session::start(&workspace);
    let response = cli.request("list", json!({}));
    assert_eq!(response["ok"], true);
    assert_eq!(response["result"], json!([good]));
    let warnings = response["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 2);
    for (directory, reason) in [
        (projects.join(id), "database"),
        (missing, "project.sqlite is required"),
    ] {
        let warning = warnings
            .iter()
            .find(|warning| {
                warning["project_id"] == directory.file_name().unwrap().to_str().unwrap()
            })
            .unwrap();
        let message = warning["message"].as_str().unwrap();
        assert!(
            message.contains(directory.to_str().unwrap()) && message.contains(reason),
            "{message}"
        );
    }
    let rows = cli.call("query", json!({"projectId":good["meta"]["id"]}));
    assert_eq!(rows["total_rows"], 2);
    assert_eq!(fs::read(corrupt).unwrap(), b"invalid database");
    cli.finish();
}

#[test]
fn restored_data_must_belong_to_the_case_before_reading_or_annotating_rows() {
    let root = tempfile::tempdir().unwrap();
    let mut cli = Session::start(root.path());
    let import = |cli: &mut Session, name: &str| {
        let path = root.path().join(format!("{name}.csv"));
        fs::write(&path, format!("name\n{name}\n")).unwrap();
        cli.call("import", json!({"path":path}))["meta"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let a = import(&mut cli, "Alice");
    let b = import(&mut cli, "Carol");
    let data = |id: &str| root.path().join("projects").join(id).join("data.parquet");
    let output = root.path().join("out.csv");
    let project = json!({"projectId":a});
    cli.call(
        "update_flag",
        json!({"projectId":a,"row_index":0,"memo":"Alice only","flag":"critical"}),
    );
    let warm = json!({"projectId":a, "search":"Alice"});
    let before = cli.call("query", warm.clone());
    let saved = fs::read(data(&a)).unwrap();
    fs::copy(data(&b), data(&a)).unwrap();
    let listing = cli.request("list", json!({}));
    assert_eq!(listing["result"].as_array().unwrap().len(), 1);
    assert_eq!(listing["result"][0]["meta"]["id"], b);
    assert_eq!(listing["warnings"][0]["project_id"], a);
    for (method, params) in [
        ("load", project.clone()),
        ("query", project.clone()),
        ("query", warm.clone()),
        (
            "cell",
            json!({"projectId":a,"columnId":"c000001","rowIndex":0}),
        ),
        (
            "update_flag",
            json!({"projectId":a,"row_index":0,"flag":"safe"}),
        ),
        (
            "bulk_preview",
            json!({"projectId":a,"target":"all","memo":"changed"}),
        ),
        ("export", json!({"projectId":a,"destination":output})),
    ] {
        let response = cli.request(method, params);
        assert_eq!(response["error"]["code"], "operation_failed", "{response}");
        assert!(
            response["error"]["message"]
                .as_str()
                .unwrap()
                .contains("data ID"),
            "{response}"
        );
    }
    assert!(!output.exists());
    fs::write(data(&a), saved).unwrap();
    assert_eq!(cli.call("query", warm), before);
    cli.finish();
}

#[test]
fn restored_copies_with_the_same_revision_cannot_reuse_membership_counts_or_bulk_previews() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("names.csv");
    fs::write(&source, "name\nAlice\nBob\n").unwrap();
    let mut cli = Session::start(root.path());
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    let db = root
        .path()
        .join("projects")
        .join(id.as_str().unwrap())
        .join("project.sqlite");
    let base = root.path().join("original.sqlite");
    fs::copy(&db, &base).unwrap();
    let critical = json!({"projectId":id, "flagFilter":"critical"});
    let alice = json!({"projectId":id, "search":"Alice"});
    let mut bulk =
        json!({"projectId":id, "target":"filtered", "flagFilter":"critical", "memo":"checked"});

    let first = cli.call(
        "update_flag",
        json!({"projectId":id, "row_index":0, "flag":"critical"}),
    );
    assert_eq!(
        cli.call("query", critical.clone())["rows"][0]["row_index"],
        0
    );
    assert_eq!(cli.call("query", alice.clone())["annotated_filtered"], 1);
    bulk["previewToken"] = cli.call("bulk_preview", bulk.clone())["previewToken"].clone();

    let restore = |row| {
        fs::copy(&base, &db).unwrap();
        let mut editor = Session::start(root.path());
        editor.call(
            "update_flag",
            json!({"projectId":id, "row_index":row, "flag":"critical", "memo":"other copy"}),
        );
        editor.finish();
    };
    restore(1);
    cli.call("list", json!({}));
    cli.call("load", json!({"projectId":id}));
    let location = cli.call(
        "locate",
        json!({"projectId":id,"rowIndex":1,"flagFilter":"critical"}),
    );
    assert_eq!(location["position"], 0);
    let page = cli.call("query", critical.clone());
    assert_eq!(page["annotation_revision"], first["revision"]);
    assert!(first["generation"].is_string());
    assert_ne!(page["annotation_generation"], first["generation"]);
    assert_eq!(
        page["annotation_generation"],
        location["annotation_generation"]
    );
    assert_eq!(page["rows"][0]["row_index"], 1);
    assert_eq!(cli.call("query", alice)["annotated_filtered"], 0);
    let mut preview = bulk.clone();
    preview.as_object_mut().unwrap().remove("previewToken");
    let mut current = bulk.clone();
    current["previewToken"] = cli.call("bulk_preview", preview)["previewToken"].clone();
    let saved = cli.call("bulk_apply", current);
    assert_eq!(saved["updated"], 1);
    let updated = cli.call("query", critical.clone());
    assert_eq!(updated["rows"][0]["memo"], "checked");
    assert_ne!(
        updated["annotation_generation"],
        page["annotation_generation"]
    );
    assert_eq!(updated["annotation_generation"], saved["generation"]);
    cli.finish();

    restore(0);
    let mut reopened = Session::start(root.path());
    let rejected = reopened.request("bulk_apply", bulk);
    assert_eq!(rejected["ok"], false, "{rejected}");
    assert_eq!(rejected["error"]["code"], "stale_preview", "{rejected}");
    assert!(rejected.to_string().contains("preview again"));
    assert_eq!(
        reopened.call("query", critical)["rows"][0]["memo"],
        "other copy"
    );
    reopened.finish();
}

#[test]
fn bulk_preview_binds_each_edit_including_an_explicit_note_clear() {
    let root = tempfile::tempdir().unwrap();
    let mut cli = Session::start(root.path());
    let path = root.path().join("input.csv");
    fs::write(&path, "event\nalpha\n").unwrap();
    let id = &cli.call("import", json!({"path":path}))["meta"]["id"];
    cli.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"memo":"keep me"}),
    );
    let mut bulk = json!({"projectId":id,"target":"selection","rowIndices":[0],"flag":"safe"});
    bulk["previewToken"] = cli.call("bulk_preview", bulk.clone())["previewToken"].clone();
    for (field, value) in [
        ("flag", json!("critical")),
        ("memo", Value::Null),
        ("tags", json!([])),
        ("add_tags", json!(["a"])),
        ("remove_tags", json!(["b"])),
        ("bookmarked", json!(true)),
    ] {
        let mut changed = bulk.clone();
        changed[field] = value;
        let reply = cli.request("bulk_apply", changed);
        assert_eq!(reply["error"]["code"], "stale_preview", "{field}: {reply}");
        assert!(
            reply.to_string().contains("preview again"),
            "{field}: {reply}"
        );
    }
    assert_eq!(cli.call("bulk_apply", bulk)["updated"], 1);
    assert_eq!(
        cli.call("query", json!({"projectId":id}))["rows"][0]["memo"],
        "keep me"
    );
    cli.finish();
}

#[test]
fn bulk_selection_requires_rows_to_match_query_filters_without_expected_result_token() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(&source, "event\nalpha\nbeta\ngamma\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path":source}))["meta"]["id"].clone();
    let mut bulk = json!({
        "projectId":id, "target":"selection", "search":"alpha", "rowIndices":[1], "flag":"safe"
    });
    for (method, token) in [("bulk_preview", None), ("bulk_apply", Some("unused"))] {
        let mut params = bulk.clone();
        if let Some(token) = token {
            params["previewToken"] = json!(token);
        }
        let rejected = cli.request(method, params);
        assert_eq!(rejected["error"]["code"], "stale_result", "{rejected}");
        assert!(
            rejected["error"]["message"]
                .as_str()
                .unwrap()
                .contains("no longer in the current result"),
            "{rejected}"
        );
    }
    assert_eq!(
        cli.call("query", json!({"projectId":id}))["annotated_total"],
        0
    );
    bulk["rowIndices"] = json!([0]);
    bulk["previewToken"] = cli.call("bulk_preview", bulk.clone())["previewToken"].clone();
    assert_eq!(cli.call("bulk_apply", bulk)["updated"], 1);
    let applied = cli.call("query", json!({"projectId":id,"flagFilter":"safe"}));
    assert_eq!(applied["total_filtered_rows"], 1);
    assert_eq!(applied["rows"][0]["row_index"], 0);
    cli.finish();
}

#[test]
fn bulk_apply_requires_a_nonempty_preview_token_at_the_cli_boundary() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(&source, "event\nalpha\nbeta\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    for (field, value) in [
        ("missing", None),
        ("null", Some(Value::Null)),
        ("empty", Some(json!(""))),
        ("whitespace", Some(json!("   "))),
    ] {
        let mut params = json!({"projectId": id, "target": "all", "flag": "safe"});
        if let Some(value) = value {
            params["previewToken"] = value;
        }
        let rejected = cli.request("bulk_apply", params);
        assert_eq!(rejected["ok"], false, "{field}: {rejected}");
        assert_eq!(
            rejected["error"]["code"], "invalid_params",
            "{field}: {rejected}"
        );
        let message = rejected["error"]["message"].as_str().unwrap();
        assert!(message.contains("previewToken"), "{field}: {message}");
        assert!(!message.contains("preview again"), "{field}: {message}");
    }
    assert_eq!(
        cli.call("query", json!({"projectId": id}))["annotated_total"],
        0
    );
    cli.finish();
}

#[test]
fn bulk_preview_rejects_preview_token_at_the_cli_boundary() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(&source, "event\nalpha\nbeta\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    for value in [Value::Null, json!(""), json!("unused")] {
        let reply = cli.request(
            "bulk_preview",
            json!({"projectId":id,"target":"all","flag":"safe","previewToken":value}),
        );
        assert_eq!(reply["error"]["code"], "invalid_params", "{reply}");
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .contains("previewToken"),
            "{reply}"
        );
    }
    let preview = cli.call(
        "bulk_preview",
        json!({"projectId":id,"target":"all","flag":"safe"}),
    );
    assert!(preview["previewToken"].is_string(), "{preview}");
    cli.finish();
}

#[test]
fn not_found_errors_identify_missing_projects_rows_and_columns() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(&source, "event\nalpha\n").unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    let missing_project = Uuid::new_v4().to_string();
    for (method, params, message) in [
        (
            "load",
            json!({"projectId": missing_project}),
            "Project not found",
        ),
        (
            "query",
            json!({"projectId": id, "sortKey": "c000999"}),
            "Unknown sort column",
        ),
        (
            "cell",
            json!({"projectId": id, "rowIndex": 99, "columnId": "c000001"}),
            "Row not found",
        ),
        (
            "cell",
            json!({"projectId": id, "rowIndex": 0, "columnId": "c000999"}),
            "not found",
        ),
    ] {
        let response = cli.request(method, params);
        assert_eq!(response["ok"], false, "{method}: {response}");
        assert_eq!(
            response["error"]["code"], "not_found",
            "{method}: {response}"
        );
        assert!(
            response["error"]["message"]
                .as_str()
                .unwrap()
                .contains(message),
            "{method}: {response}"
        );
    }
    cli.finish();
}

#[test]
fn displayed_results_guard_bulk_and_export_across_processes() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let mut reader = Session::start(&workspace);
    let source = root.path().join("input.csv");
    let destination = root.path().join("export.csv");
    fs::write(&source, "event\nalpha\nbeta\n").unwrap();
    let imported = reader.call("import", json!({"path":source}));
    let id = &imported["meta"]["id"];
    let mut writer = Session::start(&workspace);
    let query = json!({"projectId":id,"flagFilter":"critical","sortKey":"c000001","sortDirection":"desc","limit":1});
    writer.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"flag":"critical"}),
    );
    let displayed = reader.call("query", query.clone());
    let token = displayed["result_token"].as_str().unwrap();
    let bulk = json!({"projectId":id,"flagFilter":"critical","target":"filtered",
                      "sortKey":"c000001","sortDirection":"desc",
                      "expectedResultToken":token,"memo":"reviewed"});
    let export = json!({"projectId":id,"flagFilter":"critical","scope":"filtered",
                        "sortKey":"c000001","sortDirection":"desc",
                        "expectedResultToken":token,"includeAnnotations":false,
                        "destination":destination,"allowOverwrite":true});

    writer.call(
        "update_flag",
        json!({"projectId":id,"row_index":1,"memo":"keep me"}),
    );
    assert_eq!(reader.call("query", query.clone())["result_token"], token);
    assert_eq!(reader.call("bulk_preview", bulk.clone())["count"], 1);
    assert_eq!(reader.call("export", export.clone())["rows"], 1);
    let original = fs::read(&destination).unwrap();
    let mut selected = bulk.clone();
    selected["target"] = json!("selection");
    selected["rowIndices"] = json!([0]);
    let mut selected_export = export.clone();
    selected_export["scope"] = json!("selected");
    selected_export["rowIndices"] = json!([0]);
    let preview = reader.call("bulk_preview", selected.clone());
    assert_eq!(preview["count"], 1);
    assert_eq!(reader.call("export", selected_export.clone())["rows"], 1);
    let mut outside = selected.clone();
    outside["rowIndices"] = json!([1]);
    assert_eq!(reader.request("bulk_preview", outside)["ok"], false);
    let mut apply = selected.clone();
    apply["previewToken"] = preview["previewToken"].clone();
    let mut unguarded = apply.clone();
    unguarded
        .as_object_mut()
        .unwrap()
        .remove("expectedResultToken");
    assert_eq!(reader.request("bulk_apply", unguarded)["ok"], false);

    writer.call(
        "update_flag",
        json!({"projectId":id,"row_index":1,"flag":"critical"}),
    );
    for count in [2, 1] {
        if count == 1 {
            writer.call(
                "update_flag",
                json!({"projectId":id,"row_index":0,"flag":"safe"}),
            );
        }
        for (method, params) in [
            ("bulk_preview", &bulk),
            ("export", &export),
            ("bulk_preview", &selected),
            ("bulk_apply", &apply),
            ("export", &selected_export),
        ] {
            let response = reader.request(method, params.clone());
            assert_eq!(response["ok"], false, "{response}");
            assert_eq!(response["error"]["code"], "stale_result", "{response}");
            assert!(
                response.to_string().contains("results changed"),
                "{response}"
            );
        }
        assert_eq!(fs::read(&destination).unwrap(), original);
        let current = reader.call("query", query.clone());
        assert_eq!(current["total_filtered_rows"], count);
        assert_ne!(current["result_token"], token);
        if count == 2 {
            let mut next = query.clone();
            next["offset"] = json!(1);
            let page = reader.call("query", next);
            assert_eq!(page["result_token"], current["result_token"]);
        }
    }
    let current = reader.call("query", query);
    assert_eq!(current["rows"][0]["memo"], "keep me");
    let mut retry = bulk;
    retry["expectedResultToken"] = current["result_token"].clone();
    retry["previewToken"] = reader.call("bulk_preview", retry.clone())["previewToken"].clone();
    assert_eq!(reader.call("bulk_apply", retry)["updated"], 1);
    writer.finish();
    reader.finish();
}

#[test]
fn single_row_edits_check_only_the_fields_being_replaced_before_applying_the_patch() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("notes.csv");
    fs::write(&source, "item\nalpha\n").unwrap();
    let workspace = root.path().join("cases");
    let mut editor = Session::start(&workspace);
    let mut writer = Session::start(&workspace);
    let case = editor.call("import", json!({"path":source}));
    let id = &case["meta"]["id"];
    let first = writer.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"expectedMemo":null,"memo":"new\r\nnote"}),
    );
    for expected in [json!(null), json!(""), json!("new\nnote")] {
        let stale = editor.request(
            "update_flag",
            json!({"projectId":id,"row_index":0,"expectedMemo":expected,
                   "memo":null,"flag":"critical","add_tags":["stale"],"bookmarked":true}),
        );
        assert_eq!(stale["ok"], false);
        assert_eq!(stale["error"]["code"], "memo_conflict", "{stale}");
        assert_eq!(
            stale["error"]["message"],
            "The saved note changed. Review it before saving again."
        );
    }
    let page = editor.call("query", json!({"projectId":id}));
    assert_eq!(page["annotation_revision"], first["revision"]);
    assert_eq!(page["rows"][0]["memo"], "new\r\nnote");
    assert_eq!(page["annotated_total"], 0);
    writer.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"add_tags":["other"],"expectedMemo":"stale"}),
    );
    let cleared = editor.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"expectedMemo":"new\r\nnote","memo":null}),
    );
    assert!(cleared["entry"]["memo"].is_null());
    assert_eq!(cleared["entry"]["tags"], json!(["other"]));
    assert_eq!(cleared["entry"]["bookmarked"], false);
    let flagged = writer.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"flag":"critical","expectedFlag":""}),
    );
    for expected in [json!("safe"), json!(null)] {
        let stale = editor.request(
            "update_flag",
            json!({"projectId":id,"row_index":0,"expectedFlag":expected,"flag":"","memo":"stale"}),
        );
        assert_eq!(stale["error"]["code"], "conflict", "{stale}");
    }
    let same = editor.call(
        "update_flag",
        json!({"projectId":id,"row_index":0,"expectedFlag":"safe","flag":"critical"}),
    );
    assert_eq!(same["revision"], flagged["revision"]);
    assert!(same["entry"]["memo"].is_null());
    assert_eq!(same["entry"]["flag"], "critical");
    writer.finish();
    editor.finish();
}

#[test]
fn conditional_view_updates_preserve_external_edits_and_validate_display_values() {
    let root = tempfile::tempdir().unwrap();
    let mut cli = Session::start(&root.path().join("cases"));
    let path = root.path().join("data.csv");
    fs::write(&path, "event\nalpha\nbeta\n").unwrap();
    let id = &cli.call("import", json!({"path":path}))["meta"]["id"];
    let missing = cli.call("load_view", json!({"projectId":id}));
    let mut update = json!({"projectId":id,"expectedRevision":missing["revision"],
        "state":{"search":" \u{feff}alpha\u{feff} ","columnFormats":{"c000001":"+14:00"}}});
    let first = cli.call("save_view", update.clone());
    let saved = cli.call("load_view", json!({"projectId":id}));
    assert_eq!(saved["revision"], first);
    assert_eq!(saved["state"]["search"], "alpha");
    update["state"]["search"] = json!("beta");
    let conflict = cli.request("save_view", update.clone());
    assert_eq!(conflict["ok"], false);
    assert_eq!(conflict["error"]["code"], "conflict", "{conflict}");
    update["expectedRevision"] = first.clone();
    let mut other = Session::start(&root.path().join("cases"));
    let next = other.call("save_view", update.clone());
    assert_ne!(next, first);
    update["state"]["search"] = json!("stale");
    let conflict = cli.request("save_view", update.clone());
    assert_eq!(conflict["ok"], false);
    assert_eq!(conflict["error"]["code"], "conflict", "{conflict}");

    update["expectedRevision"] = next.clone();
    for invalid in [
        json!({"columnWidths":{"c000001":0}}),
        json!({"noteColumnWidth":-1}),
        json!({"logicalRow":9007199254740992_u64}),
        json!({"condition":{"column":"c000001","op":"eq","values":["alpha"]}}),
        json!({"columnFormats":{"c000001":"utc"}}),
        json!({"columnFormats":{"c000001":"-00:00"}}),
        json!({"columnFormats":{"c000001":"-12:01"}}),
        json!({"columnFormats":{"c000001":"+14:01"}}),
        json!({"columnFormats":{"c000001":"+03:60"}}),
    ] {
        update["state"] = invalid;
        assert_eq!(
            cli.request("save_view", update.clone())["ok"],
            false,
            "{update}"
        );
    }
    let current = cli.call("load_view", json!({"projectId":id}));
    assert_eq!(current["revision"], next);
    assert_eq!(current["state"]["search"], "beta");
    update["state"] = json!({"search":"\"\u{feff}alpha\"","columnFormats":{"c000001":"-12:00"}});
    cli.call("save_view", update);
    assert_eq!(
        cli.call("load_view", json!({"projectId":id}))["state"]["search"],
        "\"\u{feff}alpha\""
    );
    other.finish();
    cli.finish();
}

#[test]
fn editor_identity_and_display_values_are_checked_before_saving() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    fs::write(&path, "event\nhello\nworld\n").unwrap();
    let mut cli = Session::start(root.path());
    let id = &cli.call("import", json!({"path":path}))["meta"]["id"];
    let leaf = json!({"type":"condition","id":"a","op":"eq","column":"C000001",
        "value":"hello","sourceValues":["hello"],"negated":false});
    let group = |children: Value| json!({"id":"root","kind":"and","type":"group","collapsed":false,"children":children});
    let mut mismatched = leaf.clone();
    mismatched["sourceValues"] = json!(["world"]);
    for children in [json!([leaf, leaf]), json!([mismatched])] {
        let result = cli.request(
            "save_view",
            json!({"projectId":id,"state":{"condition":group(children)}}),
        );
        assert_eq!(result["ok"], false);
    }
    assert_eq!(
        cli.call("load_view", json!({"projectId":id}))["status"],
        "missing"
    );
    cli.call(
        "save_view",
        json!({"projectId":id,"state":{"condition":group(json!([leaf])),
        "groupPanel":{"open":true,"columns":["C000001"],"granularities":{"C000001":"exact"},
            "sortBy":"name","sortDirection":"asc","filter":null},
        "hiddenColumns":["C000001"],"columnOrder":["C000001"],"frozenThrough":"C000001",
        "columnWidths":{"C000001":123},"columnFormats":{"C000001":"iso"}}}),
    );
    let saved = cli.call("load_view", json!({"projectId":id}));
    let state = &saved["state"];
    assert_eq!(state["condition"]["children"][0]["column"], "c000001");
    assert_eq!(state["groupPanel"]["columns"][0], "c000001");
    assert_eq!(state["groupPanel"]["granularities"]["c000001"], "exact");
    assert_eq!(state["hiddenColumns"][0], "c000001");
    assert_eq!(state["columnOrder"][0], "c000001");
    assert_eq!(state["frozenThrough"], "c000001");
    assert_eq!(state["columnWidths"]["c000001"].as_f64(), Some(123.0));
    assert_eq!(state["columnFormats"]["c000001"], "iso");
    let duplicate = json!({"columnWidths":{"c000001":123,"C000001":456}});
    assert_eq!(
        cli.request("save_view", json!({"projectId":id,"state":duplicate}))["ok"],
        false
    );
    assert_eq!(cli.call("load_view", json!({"projectId":id})), saved);
}

#[test]
fn analysis_and_csv_only_decode_annotations_they_need() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    fs::write(&path, "n,event\n1,hello\n2,world\n").unwrap();
    let mut cli = Session::start(root.path());
    let id = &cli.call("import", json!({"path":path}))["meta"]["id"];
    for index in 0..2 {
        cli.call(
            "update_flag",
            json!({"projectId":id,"row_index":index,"flag":"critical"}),
        );
    }
    let db = root
        .path()
        .join("projects")
        .join(id.as_str().unwrap())
        .join("project.sqlite");
    rusqlite::Connection::open(db)
        .unwrap()
        .execute("UPDATE annotations SET entry='invalid' WHERE row_id=1", [])
        .unwrap();
    cli.call(
        "cell",
        json!({"projectId":id,"columnId":"C000001","rowIndex":0}),
    );
    let page = cli.call(
        "query",
        json!({"projectId":id,"pageColumns":["C000001"],"limit":1}),
    );
    assert_eq!(page["rows"][0]["cells"]["c000001"]["text"], "1");
    let duplicate = cli.request(
        "query",
        json!({"projectId":id,"pageColumns":["C000001","c000001"],"limit":1}),
    );
    assert_eq!(duplicate["ok"], false);
    let preview = cli.call(
        "bulk_preview",
        json!({"projectId":id,"target":"filtered","search":"hello","flag":"safe"}),
    );
    assert_eq!(preview["count"], 1);
    cli.call("stats", json!({"projectId":id,"column":"C000001"}));
    cli.call(
        "group_tree",
        json!({"projectId":id,"groupColumns":["C000002"]}),
    );
    let hist = cli.call(
        "histogram",
        json!({"projectId":id,"column":"C000001","search":"hello"}),
    );
    let flags: u64 = hist["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["flags"]["critical"].as_u64().unwrap())
        .sum();
    assert_eq!(flags, 1);
    let bare = cli.call(
        "export",
        json!({"projectId":id,"columns":["C000001"],"includeAnnotations":false,
        "destination":root.path().join("plain.csv")}),
    );
    assert_eq!(bare["rows"], 2);
    let selected = cli.call(
        "export",
        json!({"projectId":id,"scope":"selected","rowIndices":[0],
        "destination":root.path().join("selected.csv")}),
    );
    assert_eq!(selected["rows"], 1);
    let all = root.path().join("all.csv");
    assert_eq!(
        cli.request("export", json!({"projectId":id,"destination":all}))["ok"],
        false
    );
    assert!(!all.exists());
}

#[test]
fn compact_selection_distinguishes_generated_and_literal_headers() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("columns.csv");
    let mut cli = Session::start(root.path());
    let mut request = json!({"path":path, "importOptions":{"recover":true}});
    fs::write(&path, "user\nalice,junk\n").unwrap();
    let sample = cli.call("preview_import", request.clone());
    fs::write(&path, "user,column 2\nalice,important\n").unwrap();
    let literal = cli.call("preview_import", request.clone());
    assert_eq!(sample["columnSources"], literal["columnSources"]);
    assert_ne!(sample["columnSchema"], literal["columnSchema"]);
    request["columnSelection"] = json!({"schema":sample["columnSchema"],"exclude":[1]});
    assert_eq!(cli.request("import", request)["ok"], false);
    cli.finish();
}

#[test]
fn cli_preview_token_rejects_a_changed_source_until_refreshed() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    fs::write(&path, "value\nfirst\n").unwrap();
    let mut cli = Session::start(&root.path().join("cases"));
    let sample = cli.call("preview_import", json!({"path":path}));
    let token = sample["previewToken"].as_str().unwrap().to_owned();
    assert!(!token.is_empty());
    fs::write(&path, "value\nsecond\n").unwrap();
    let rejected = cli.request("import", json!({"path":path,"previewToken":token}));
    assert_eq!(rejected["ok"], false, "{rejected}");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .unwrap()
            .contains("changed since the preview"),
        "{rejected}"
    );
    assert!(cli.call("list", json!({})).as_array().unwrap().is_empty());
    let refreshed = cli.call("preview_import", json!({"path":path}));
    assert_ne!(refreshed["previewToken"], sample["previewToken"]);
    let imported = cli.call(
        "import",
        json!({"path":path,"previewToken":refreshed["previewToken"]}),
    );
    assert_eq!(imported["meta"]["total_records"], 1);
    cli.finish();
}

#[test]
fn compact_selection_checks_wide_json_schema_and_indices() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("wide.jsonl");
    let mut cli = Session::start(root.path());
    let object = (0..2048)
        .map(|i| (format!("key{i}"), i))
        .collect::<std::collections::BTreeMap<_, _>>();
    fs::write(&path, json!({ "x".repeat(2100): object }).to_string()).unwrap();
    let sample = cli.call("preview_import", json!({"path":path}));
    let columns = sample["columnSources"].as_array().unwrap();
    let exclude: Vec<_> = (0..columns.len() - 1).collect();
    let request = |indices: &[usize]| {
        json!({"path":path, "columnSelection":{
            "schema":sample["columnSchema"], "exclude":indices
        }})
    };
    for invalid in [vec![0, 0], vec![columns.len()]] {
        assert_eq!(cli.request("import", request(&invalid))["ok"], false);
    }
    let imported = cli.call("import", request(&exclude));
    let kept = imported["meta"]["columns"].as_array().unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(&kept[0]["source"], columns.last().unwrap());
    fs::write(&path, r#"{"changed":"schema"}"#).unwrap();
    assert_eq!(cli.request("import", request(&[]))["ok"], false);
    cli.finish();
}

#[test]
fn export_import_report_writes_complete_diagnostics_and_rejects_overwrite() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("damaged.jsonl");
    fs::write(
        &source,
        format!("{}{{\"value\":\"kept\"}}\n", "not-json\n".repeat(3)),
    )
    .unwrap();
    let mut cli = Session::start(&root.path().join("workspace"));
    let imported = cli.call(
        "import",
        json!({"path": source, "importOptions": {"recover": true}}),
    );
    let id = imported["meta"]["id"].clone();
    assert_eq!(imported["meta"]["import_report"]["issueCount"], 3);
    assert_eq!(imported["meta"]["import_report"]["importedRecords"], 1);

    let destination = root.path().join("import-report.jsonl");
    let destination_text = destination.to_string_lossy().into_owned();
    let result = cli.call(
        "export_import_report",
        json!({"projectId": id, "destination": destination_text}),
    );
    assert_eq!(
        result,
        json!({
            "destination": destination_text,
            "issuesWritten": 3,
            "complete": true,
        })
    );
    let report = fs::read_to_string(&destination).unwrap();
    let entries: Vec<Value> = report
        .lines()
        .map(|line| serde_json::from_str(line).expect("report line JSON"))
        .collect();
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[0]["type"], "summary");
    assert_eq!(entries[0]["version"], CURRENT);
    assert_eq!(entries[0]["diagnosticsComplete"], true);
    assert_eq!(entries[0]["project"]["id"], id);
    assert_eq!(entries[0]["report"]["issues"], json!([]));
    for (index, entry) in entries[1..].iter().enumerate() {
        assert_eq!(entry["type"], "issue");
        assert_eq!(entry["sourceRecord"], index + 1);
        assert_eq!(entry["action"], "skipped");
    }

    let refused = cli.request(
        "export_import_report",
        json!({"projectId": id, "destination": destination_text, "allowOverwrite": false}),
    );
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["error"]["code"], "overwrite_required");
    assert!(refused["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Overwrite confirmation required"));
    assert_eq!(fs::read_to_string(&destination).unwrap(), report);

    let missing_destination = root.path().join("missing-report.jsonl");
    let missing = cli.request(
        "export_import_report",
        json!({
            "projectId": Uuid::new_v4().to_string(),
            "destination": missing_destination.to_string_lossy(),
        }),
    );
    assert_eq!(missing["ok"], false);
    assert_eq!(missing["error"]["code"], "not_found");
    assert!(missing["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Project not found"));
    assert!(!missing_destination.exists());
    cli.finish();
}

fn python_executable() -> std::ffi::OsString {
    std::env::var_os("PYTHON").unwrap_or_else(|| {
        if cfg!(windows) {
            "python".into()
        } else {
            "python3".into()
        }
    })
}

#[test]
fn automate_example_imports_and_searches_through_the_cli() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(
        &source,
        "user,event\nalice,login\nbob,logout\nalice,logout\n",
    )
    .unwrap();
    let output = Command::new(python_executable())
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/automate.py"))
        .arg("--cli")
        .arg(env!("CARGO_BIN_EXE_trivium-cli"))
        .arg("--workspace")
        .arg(root.path().join("workspace"))
        .arg("--source")
        .arg(&source)
        .arg("--search")
        .arg("alice")
        .output()
        .expect("failed to run examples/automate.py");
    assert!(
        output.status.success(),
        "examples/automate.py failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value =
        serde_json::from_slice(&output.stdout).expect("automate.py emits query result JSON");
    assert_eq!(result["total_filtered_rows"], 2);
    let rows = result["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["row_index"], 0);
    assert_eq!(rows[1]["row_index"], 2);
    assert_eq!(rows[0]["cells"]["c000002"]["text"], "login");
}

#[test]
fn cli_relative_workspace_from_app_data_protects_parent_preferences() {
    let root = tempfile::tempdir().unwrap();
    let app_data = root.path().join("com.trivium.app");
    fs::create_dir_all(app_data.join("themes")).unwrap();
    let preference = app_data.join("theme.json");
    fs::write(&preference, b"desktop theme").unwrap();
    let source = root.path().join("source.csv");
    fs::write(&source, "event\nalpha\n").unwrap();
    let mut cli = Session::start_with(Path::new("trivium"), Some(&app_data));
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    let reply = cli.request(
        "export",
        json!({
            "projectId": id,
            "destination": preference,
            "allowOverwrite": true,
        }),
    );
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["error"]["code"], "invalid_input");
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("managed case storage"),
        "{reply}"
    );
    assert_eq!(fs::read(&preference).unwrap(), b"desktop theme");
    cli.finish();
}

#[test]
fn cli_desktop_workspace_protects_parent_preferences_from_export_overwrite() {
    let root = tempfile::tempdir().unwrap();
    let app_data = root.path().join("com.trivium.app");
    let workspace = app_data.join("trivium");
    let protected: Vec<(std::path::PathBuf, &[u8])> = vec![
        (app_data.join("theme.json"), b"desktop theme"),
        (app_data.join("appearance.json"), b"desktop appearance"),
        (app_data.join("table-text-size.json"), b"90"),
        (
            app_data.join("themes/investigation.json"),
            b"desktop theme profile",
        ),
        (
            app_data.join("appearance/wallpaper.bin"),
            b"desktop wallpaper",
        ),
    ];
    for (path, contents) in &protected {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }
    let source = root.path().join("source.csv");
    fs::write(&source, "event\nalpha\n").unwrap();
    let mut cli = Session::start(&workspace);
    let id = cli.call("import", json!({"path": source}))["meta"]["id"].clone();
    for (path, contents) in &protected {
        let reply = cli.request(
            "export",
            json!({
                "projectId": id,
                "destination": path,
                "allowOverwrite": true,
            }),
        );
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["error"]["code"], "invalid_input");
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .contains("managed case storage"),
            "{reply}"
        );
        assert_eq!(fs::read(path).unwrap(), *contents, "{}", path.display());
    }
    let new_theme = app_data.join("themes/new.json");
    let reply = cli.request(
        "export",
        json!({
            "projectId": id,
            "destination": new_theme,
            "allowOverwrite": true,
        }),
    );
    assert_eq!(reply["ok"], false, "{reply}");
    assert!(!new_theme.exists());
    cli.finish();
}

#[test]
fn automate_example_surfaces_top_level_warnings() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    fs::create_dir_all(workspace.join("projects").join(Uuid::new_v4().to_string())).unwrap();
    let output = Command::new(python_executable())
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/automate.py"))
        .arg("--cli")
        .arg(env!("CARGO_BIN_EXE_trivium-cli"))
        .arg("--workspace")
        .arg(&workspace)
        .output()
        .expect("failed to run examples/automate.py");
    assert!(
        output.status.success(),
        "examples/automate.py failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("trivium warning"), "{stderr}");
    assert!(stderr.contains("Cannot read saved case"), "{stderr}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("No saved cases"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[cfg(unix)]
#[test]
fn overwrite_checks_preserve_the_active_sqlite_writer_lock() {
    use std::sync::{Arc, Mutex};
    use trivium_engine::{
        export::{write_export_file, SelectedOutput},
        jobs::{queue_job, JobContext, JobKind},
        ops::bulk::{bulk_preview, bulk_update_with_job, BulkAnnotatePayload},
        store::ProjectsStore,
    };

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let source = root.path().join("source.csv");
    fs::write(&source, "id\n".to_owned() + &"a\n".repeat(300)).unwrap();
    let mut cli = Session::start(root.path());
    let project_id: Uuid =
        serde_json::from_value(cli.call("import", json!({"path":source}))["meta"]["id"].clone())
            .unwrap();
    let edit: BulkAnnotatePayload = serde_json::from_value(json!({
        "projectId":project_id, "target":"selection", "rowIndices":(0..257).collect::<Vec<_>>(), "memo":"bulk"
    })).unwrap();
    let preview = bulk_preview(&store, edit.clone()).unwrap();
    let second = json!({"projectId":project_id,"row_index":296,"memo":"second"});
    let output = root.path().join("output.csv");
    let alias = root.path().join("alias.csv");
    fs::write(&output, "before").unwrap();
    let result = Arc::new(Mutex::new(None));
    let job = JobContext::with_job(
        queue_job(JobKind::Mutation, Some(project_id)).unwrap(),
        Some(Arc::new({
            let result = result.clone();
            let store = store.clone();
            let cli = Mutex::new(cli);
            let second = second.clone();
            move |event| {
                if event.message.as_deref() != Some("Saving annotations") || event.done != 256 {
                    return;
                }
                write_export_file(&store, &output, true, b"after").unwrap();
                fs::hard_link(
                    store
                        .database_path(&project_id)
                        .with_file_name("project.sqlite-shm"),
                    &alias,
                )
                .unwrap();
                let selection = SelectedOutput::capture(&alias).unwrap();
                assert!(write_export_file(
                    &store.clone().with_selected_output(selection),
                    &alias,
                    true,
                    b"no"
                )
                .is_err());
                *result.lock().unwrap() =
                    Some(cli.lock().unwrap().request("update_flag", second.clone()));
            }
        })),
    );
    let bulk =
        bulk_update_with_job(&store, edit.with_preview(preview.preview_token), &job).unwrap();
    let rejected = result.lock().unwrap().take().unwrap();
    assert_eq!(rejected["ok"], false, "{rejected}");
    assert!(rejected["error"]["message"]
        .as_str()
        .unwrap()
        .contains("locked"));
    let mut retry = Session::start(root.path());
    assert_eq!(
        retry.call("update_flag", second)["revision"],
        bulk.revision + 1
    );
    retry.finish();
    let db = rusqlite::Connection::open(store.database_path(&project_id)).unwrap();
    let count = |memo: &str| {
        db.query_row(
            "SELECT count(*) FROM annotations WHERE json_extract(entry,'$.memo')=?1",
            [memo],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!((count("bulk"), count("second")), (257, 1));
    assert_eq!(
        db.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
}
