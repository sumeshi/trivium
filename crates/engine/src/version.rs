//! Projects, presets and CLI clients share the release's major and minor version.
use semver::Version;
use serde::{de::DeserializeOwned, Deserialize};
use std::sync::LazyLock;

pub const CURRENT: &str = env!("CARGO_PKG_VERSION");
static RELEASE: LazyLock<Version> = LazyLock::new(|| Version::parse(CURRENT).unwrap());

pub fn require_compatible(kind: &str, version: &str) -> Result<(), String> {
    let current = &*RELEASE;
    let parsed = Version::parse(version).map_err(|_| format!("Invalid {kind} version."))?;
    if parsed.major == current.major && parsed.minor == current.minor {
        return Ok(());
    }
    Err(format!(
        "Incompatible {kind}. Created with Trivium {version}. This build supports {}.{}.x.",
        current.major, current.minor
    ))
}

pub(crate) fn decode<T: DeserializeOwned>(
    kind: &str,
    bytes: &[u8],
    version: fn(&T) -> &str,
) -> Result<T, String> {
    match serde_json::from_slice(bytes) {
        Ok(value) => {
            require_compatible(kind, version(&value))?;
            Ok(value)
        }
        Err(error) => {
            // A different release may have changed required fields. Report the creator first.
            #[derive(Deserialize)]
            struct Creator {
                #[serde(alias = "created_with_version")]
                version: String,
            }
            if let Ok(creator) = serde_json::from_slice::<Creator>(bytes) {
                require_compatible(kind, &creator.version)?;
                return Err(format!(
                    "Invalid {kind}. Created with Trivium {}. {error}",
                    creator.version
                ));
            }
            Err(format!("failed to parse {kind}: {error}"))
        }
    }
}
