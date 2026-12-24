//! Explicit WebView2 settings for the owned Windows debug automation window.
//! This module is absent from production builds and never changes user cases.

use std::{
    ffi::OsStr,
    fs,
    path::{Component, Path, PathBuf},
};

use anyhow::{bail, Context, Result};
use tauri::utils::config::{AppDirectoriesOverride, WindowConfig};

const NATIVE_TEST_IDENTIFIER: &str = "com.trivium.native-tests";
const APP_DATA_ROOT_ENV: &str = "TRIVIUM_NATIVE_APP_DATA_ROOT";
const NATIVE_WORKSPACE_MARKER: &str = ".trivium-native-workspace";
const NATIVE_WORKSPACE_MARKER_TEXT: &str = "trivium-native-workspace\n";

pub struct NativeWindow {
    config: WindowConfig,
    profile: PathBuf,
    arguments: String,
}

fn settings(
    automation: bool,
    identifier: &str,
    window: &WindowConfig,
    port: Option<&str>,
    profile: Option<&Path>,
) -> Result<Option<NativeWindow>> {
    if !automation {
        return Ok(None);
    }
    // Windows known folders ignore APPDATA/LOCALAPPDATA overrides. Reject the
    // normal namespace before any configured WebView or case store is opened.
    if identifier != NATIVE_TEST_IDENTIFIER {
        bail!("Windows native automation requires the dedicated com.trivium.native-tests build; production case storage was not opened.");
    }
    let port = port
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|value| *value != 0)
        .context("Windows native automation requires TRIVIUM_NATIVE_DEBUG_PORT in 1..=65535")?;
    let profile = profile
        .filter(|value| value.is_absolute())
        .context("Windows native automation requires an absolute TRIVIUM_NATIVE_PROFILE")?;
    // Preserve Wry's normal WebView2 feature defaults when no custom arguments
    // were configured. These options go through the WebView2 API, not env aliases.
    let base = window
        .additional_browser_args
        .as_deref()
        .unwrap_or("--disable-features=msWebOOUI,msPdfOOUI,msSmartScreenProtection");
    Ok(Some(NativeWindow {
        config: window.clone(),
        profile: profile.to_owned(),
        arguments: format!(
            "{base} --remote-debugging-address=127.0.0.1 --remote-debugging-port={port}"
        ),
    }))
}

fn require_physical_directory(path: &Path, label: &str) -> Result<()> {
    let metadata = fs::symlink_metadata(path)
        .with_context(|| format!("{label} must be an existing directory: {}", path.display()))?;
    if metadata.file_type().is_symlink() {
        bail!("{label} must not be a symlink: {}", path.display());
    }
    if !metadata.is_dir() {
        bail!("{label} must be a directory: {}", path.display());
    }
    Ok(())
}

fn app_data_root(identifier: &str, root: Option<&OsStr>) -> Result<PathBuf> {
    if identifier != NATIVE_TEST_IDENTIFIER {
        bail!("Windows native app-data isolation is limited to the com.trivium.native-tests automation build.");
    }
    let root = root.context("Windows native automation requires TRIVIUM_NATIVE_APP_DATA_ROOT")?;
    let root = PathBuf::from(root);
    if !root.is_absolute() {
        bail!("Windows native automation requires an absolute TRIVIUM_NATIVE_APP_DATA_ROOT");
    }
    if root
        .components()
        .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        bail!("Windows native automation requires a normalized TRIVIUM_NATIVE_APP_DATA_ROOT");
    }
    if root.file_name().and_then(OsStr::to_str) != Some(NATIVE_TEST_IDENTIFIER) {
        bail!(
            "Windows native automation requires TRIVIUM_NATIVE_APP_DATA_ROOT to use the isolated native-test identifier"
        );
    }
    let data = root
        .parent()
        .context("TRIVIUM_NATIVE_APP_DATA_ROOT must stay under a workspace data directory")?;
    if data.file_name().and_then(OsStr::to_str) != Some("data") {
        bail!("TRIVIUM_NATIVE_APP_DATA_ROOT must stay under a workspace data directory");
    }
    let workspace = data
        .parent()
        .context("TRIVIUM_NATIVE_APP_DATA_ROOT must stay inside a marked workspace")?;
    if workspace.parent().is_none() {
        bail!(
            "TRIVIUM_NATIVE_APP_DATA_ROOT must stay inside a marked workspace, not a filesystem root"
        );
    }
    require_physical_directory(workspace, "Windows native workspace root")?;
    require_physical_directory(data, "Windows native workspace data directory")?;
    require_physical_directory(&root, "Windows native app-data root")?;
    let marker = workspace.join(NATIVE_WORKSPACE_MARKER);
    let marker_metadata = fs::symlink_metadata(&marker).with_context(|| {
        format!(
            "Windows native automation requires the test workspace marker: {}",
            marker.display()
        )
    })?;
    if marker_metadata.file_type().is_symlink() {
        bail!(
            "Windows native workspace marker must not be a symlink: {}",
            marker.display()
        );
    }
    if !marker_metadata.is_file() {
        bail!(
            "Windows native workspace marker must be a regular file: {}",
            marker.display()
        );
    }
    let marker_text = fs::read_to_string(&marker)
        .with_context(|| format!("failed to read {}", marker.display()))?;
    if marker_text != NATIVE_WORKSPACE_MARKER_TEXT {
        bail!(
            "Windows native workspace marker is invalid: {}",
            marker.display()
        );
    }
    let canonical_workspace = fs::canonicalize(workspace)
        .with_context(|| format!("failed to resolve workspace {}", workspace.display()))?;
    let canonical_root = fs::canonicalize(&root)
        .with_context(|| format!("failed to resolve app-data root {}", root.display()))?;
    if canonical_root
        != canonical_workspace
            .join("data")
            .join(NATIVE_TEST_IDENTIFIER)
    {
        bail!(
            "TRIVIUM_NATIVE_APP_DATA_ROOT must stay inside the marked workspace without symlink traversal"
        );
    }
    Ok(root)
}

// Also type-check the Tauri builder API during host-side unit checks.
#[cfg_attr(test, allow(dead_code))]
pub fn prepare(
    mut context: tauri::Context<tauri::Wry>,
) -> Result<(tauri::Context<tauri::Wry>, Option<NativeWindow>)> {
    if std::env::var("TAURI_WEBVIEW_AUTOMATION").as_deref() != Ok("true") {
        return Ok((context, None));
    }
    let profile = std::env::var_os("TRIVIUM_NATIVE_PROFILE").map(PathBuf::from);
    let native = {
        let config = context.config_mut();
        let identifier = config.identifier.clone();
        let window = config
            .app
            .windows
            .iter_mut()
            .find(|window| window.label == "main")
            .context("Windows native automation requires the configured main window")?;
        let native = settings(
            true,
            &identifier,
            window,
            std::env::var("TRIVIUM_NATIVE_DEBUG_PORT").ok().as_deref(),
            profile.as_deref(),
        )?;
        if native.is_some() {
            window.create = false;
            let root = app_data_root(&identifier, std::env::var_os(APP_DATA_ROOT_ENV).as_deref())?;
            config.app.app_directories_override = Some(AppDirectoriesOverride::Root(root));
        }
        native
    };
    Ok((context, native))
}

impl NativeWindow {
    #[cfg_attr(test, allow(dead_code))]
    pub fn create(self, app: &tauri::App<tauri::Wry>) -> Result<()> {
        tauri::WebviewWindowBuilder::from_config(app, &self.config)?
            .additional_browser_args(&self.arguments)
            .data_directory(self.profile)
            .build()
            .context("failed to create the Windows native automation WebView")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile() -> PathBuf {
        std::env::temp_dir().join("trivium-native-test-profile")
    }

    #[test]
    fn normal_debug_launch_ignores_automation_settings() {
        assert!(settings(
            false,
            "com.trivium.app",
            &WindowConfig::default(),
            None,
            None
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn automation_rejects_the_normal_namespace_before_opening_a_window() {
        for identifier in ["com.trivium.app", "com.trivium.other"] {
            assert!(settings(
                true,
                identifier,
                &WindowConfig::default(),
                Some("12345"),
                Some(&profile())
            )
            .is_err());
        }
    }

    #[test]
    fn automation_rejects_missing_or_invalid_endpoint_and_profile() {
        let window = WindowConfig::default();
        for port in [None, Some("0"), Some("65536"), Some("not-a-port")] {
            assert!(settings(
                true,
                "com.trivium.native-tests",
                &window,
                port,
                Some(&profile())
            )
            .is_err());
        }
        for profile in [None, Some(Path::new("relative/profile"))] {
            assert!(settings(
                true,
                "com.trivium.native-tests",
                &window,
                Some("12345"),
                profile
            )
            .is_err());
        }
    }

    struct TestWorkspace {
        root: PathBuf,
        app_data: PathBuf,
    }

    impl TestWorkspace {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("trivium-native-test-{}", uuid::Uuid::new_v4()));
            let app_data = root.join("data").join(NATIVE_TEST_IDENTIFIER);
            fs::create_dir_all(&app_data).unwrap();
            fs::write(
                root.join(NATIVE_WORKSPACE_MARKER),
                NATIVE_WORKSPACE_MARKER_TEXT,
            )
            .unwrap();
            Self { root, app_data }
        }
    }

    impl Drop for TestWorkspace {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn app_data_isolation_is_limited_to_dedicated_absolute_automation_roots() {
        let workspace = TestWorkspace::new();
        assert_eq!(
            app_data_root(NATIVE_TEST_IDENTIFIER, Some(workspace.app_data.as_os_str())).unwrap(),
            workspace.app_data
        );
        for identifier in ["com.trivium.app", "com.trivium.other"] {
            assert!(app_data_root(identifier, Some(workspace.app_data.as_os_str())).is_err());
        }
        assert!(app_data_root(NATIVE_TEST_IDENTIFIER, None).is_err());
        assert!(app_data_root(
            NATIVE_TEST_IDENTIFIER,
            Some(Path::new("relative/root").as_os_str())
        )
        .is_err());
    }

    #[test]
    fn app_data_isolation_requires_a_marked_workspace_and_matching_layout() {
        let missing_marker = TestWorkspace::new();
        fs::remove_file(missing_marker.root.join(NATIVE_WORKSPACE_MARKER)).unwrap();
        assert!(app_data_root(
            NATIVE_TEST_IDENTIFIER,
            Some(missing_marker.app_data.as_os_str())
        )
        .is_err());

        let invalid_marker = TestWorkspace::new();
        fs::write(
            invalid_marker.root.join(NATIVE_WORKSPACE_MARKER),
            "not the marker",
        )
        .unwrap();
        assert!(app_data_root(
            NATIVE_TEST_IDENTIFIER,
            Some(invalid_marker.app_data.as_os_str())
        )
        .is_err());

        let unnormalized = TestWorkspace::new();
        let with_parent = unnormalized
            .app_data
            .join("..")
            .join(NATIVE_TEST_IDENTIFIER);
        assert!(app_data_root(NATIVE_TEST_IDENTIFIER, Some(with_parent.as_os_str())).is_err());

        let wrong_parent = TestWorkspace::new();
        let misplaced = wrong_parent.root.join("other").join(NATIVE_TEST_IDENTIFIER);
        fs::create_dir_all(&misplaced).unwrap();
        assert!(app_data_root(NATIVE_TEST_IDENTIFIER, Some(misplaced.as_os_str())).is_err());

        let regular_file = TestWorkspace::new();
        fs::remove_dir(&regular_file.app_data).unwrap();
        fs::write(&regular_file.app_data, b"fixture").unwrap();
        assert!(app_data_root(
            NATIVE_TEST_IDENTIFIER,
            Some(regular_file.app_data.as_os_str())
        )
        .is_err());
        assert!(app_data_root(NATIVE_TEST_IDENTIFIER, Some(Path::new("/").as_os_str())).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn app_data_isolation_rejects_symlink_roots_and_components() {
        use std::os::unix::fs::symlink;

        let workspace = TestWorkspace::new();
        let alias = workspace.root.with_file_name(format!(
            "trivium-native-test-alias-{}",
            uuid::Uuid::new_v4()
        ));
        symlink(&workspace.root, &alias).unwrap();
        let aliased_root = alias.join("data").join(NATIVE_TEST_IDENTIFIER);
        assert!(app_data_root(NATIVE_TEST_IDENTIFIER, Some(aliased_root.as_os_str())).is_err());
        fs::remove_file(&alias).unwrap();

        let linked = TestWorkspace::new();
        let target = std::env::temp_dir().join(format!(
            "trivium-native-test-target-{}",
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(&target).unwrap();
        fs::remove_dir(&linked.app_data).unwrap();
        symlink(&target, &linked.app_data).unwrap();
        assert!(app_data_root(NATIVE_TEST_IDENTIFIER, Some(linked.app_data.as_os_str())).is_err());
        fs::remove_file(&linked.app_data).unwrap();
        let _ = fs::remove_dir_all(&target);

        let marker_link = TestWorkspace::new();
        let marker_target = marker_link.root.join("marker-target");
        fs::write(&marker_target, NATIVE_WORKSPACE_MARKER_TEXT).unwrap();
        let marker = marker_link.root.join(NATIVE_WORKSPACE_MARKER);
        fs::remove_file(&marker).unwrap();
        symlink(&marker_target, &marker).unwrap();
        assert!(app_data_root(
            NATIVE_TEST_IDENTIFIER,
            Some(marker_link.app_data.as_os_str())
        )
        .is_err());
    }

    #[test]
    fn dedicated_window_preserves_its_config_and_gets_an_explicit_endpoint() {
        let window = WindowConfig {
            title: "Preserved window".into(),
            additional_browser_args: Some("--disable-features=Example".into()),
            ..WindowConfig::default()
        };
        let options = settings(
            true,
            "com.trivium.native-tests",
            &window,
            Some("12345"),
            Some(&profile()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(options.profile, profile());
        assert_eq!(options.config.title, "Preserved window");
        assert!(options.arguments.starts_with("--disable-features=Example "));
        assert!(options.arguments.ends_with("--remote-debugging-port=12345"));
        assert!(options
            .arguments
            .contains("--remote-debugging-address=127.0.0.1"));
    }
}
