fn main() {
    tauri_build::build();

    let manifest = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let themes = manifest.join("../definitions/themes");
    println!("cargo:rerun-if-changed={}", themes.display());
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(&themes).expect("definitions/themes must be present") {
        let path = entry.expect("failed to read theme definition entry").path();
        if path.extension().and_then(|extension| extension.to_str()) != Some("json") {
            continue;
        }
        assert!(path.is_file(), "theme definitions must be JSON files");
        println!("cargo:rerun-if-changed={}", path.display());
        let stem = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .expect("theme definition name is not UTF-8");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
        let definition: serde_json::Value = serde_json::from_str(&text)
            .unwrap_or_else(|error| panic!("invalid theme definition {}: {error}", path.display()));
        let id = definition
            .get("id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| panic!("theme definition {} has no string id", path.display()));
        assert_eq!(
            id,
            stem,
            "theme definition ID must match its filename: {}",
            path.display()
        );
        ids.push(id.to_owned());
    }
    ids.sort();
    ids.dedup();
    let mut source = String::from("pub(crate) const BUILTIN_THEME_IDS: &[&str] = &[\n");
    for id in ids {
        source.push_str(&format!("    {id:?},\n"));
    }
    source.push_str("];\n");
    std::fs::write(
        std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("builtin_themes.rs"),
        source,
    )
    .expect("failed to embed built-in theme IDs");
}
