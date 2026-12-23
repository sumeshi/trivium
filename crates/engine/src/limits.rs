//! Canonical limits for user-managed definitions shared by the engine, desktop shell and UI.

/// Maximum encoded size of a format definition file or serialized definition.
pub const MAX_FORMAT_BYTES: usize = 256 * 1024;

/// Maximum UTF-8 byte size of a theme profile.
pub const MAX_THEME_BYTES: usize = 64 * 1024;

/// Maximum number of saved user theme profiles.
pub const MAX_USER_THEMES: usize = 128;
