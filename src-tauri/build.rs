fn main() {
    tauri_build::build();

    let manifest = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let themes = manifest.join("../definitions/themes");
    println!("cargo:rerun-if-changed={}", themes.display());
    let mut ids = std::fs::read_dir(&themes)
        .expect("definitions/themes must be present")
        .map(|entry| entry.expect("failed to read theme definition entry").path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .map(|path| {
            assert!(path.is_file(), "theme definitions must be JSON files");
            path.file_stem()
                .unwrap()
                .to_str()
                .expect("theme definition name is not UTF-8")
                .to_owned()
        })
        .collect::<Vec<_>>();
    ids.sort();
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
