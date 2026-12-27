mod appearance;
mod bounded_file;
mod bulk;
mod cell;
mod close;
mod export;
mod extract;
mod flags;
mod formats;
mod group;
mod histogram;
mod import_tools;
mod iocs;
mod job;
mod logs;
mod nearby;
mod preferences;
mod preset;
mod projects;
mod rows;
mod save_destination;
mod source_access;
mod stats;
mod storage_worker;
mod tags;
mod themes;
mod time;
mod value_validation;
mod view;

// Public command functions, re-exported for `generate_handler!` in main.rs
// (which uses bare identifiers). The hidden `__cmd__*` / `__tauri_command_name_*`
// macros are `#[macro_export]`ed by the command macro at the crate root and are
// resolved textually by the handler — they must NOT be re-exported here:
// path-based re-exports of macro-expanded `#[macro_export]` macros are
// rejected by rustc (rust-lang/rust#52234).
pub use appearance::{clear_wallpaper, import_wallpaper, load_wallpaper};
pub use bounded_file::read_import_text;
pub use bulk::{bulk_preview, bulk_undo, bulk_update};
pub use cell::{get_cell, get_comparison_rows, get_row_cells, get_row_time_columns};
pub use close::{app_close_requested, cancel_app_close, finish_app_close};
pub(crate) use close::{request_app_close, CloseState};
pub use export::export_project;
pub use extract::extract_values;
pub use flags::update_flag;
pub use formats::{delete_format, list_formats, save_format};
pub use group::{group_tree, open_group_csv};
pub use histogram::histogram;
pub use import_tools::{export_import_report, preview_import, preview_skipped_records};
pub use iocs::{export_iocs, import_iocs, save_iocs};
pub use job::{cancel_operation_request, cancel_request_jobs};
pub use logs::{count_log, open_logs_csv};
pub use nearby::open_nearby_csv;
pub use preferences::{read_preference, write_preference};
pub use preset::{load_preset, save_preset};
pub use projects::{
    create_project, delete_project, list_projects, load_column_kinds, load_project,
    open_projects_folder, preview_datetime_format, project_exists, save_datetime_format,
    save_project_description,
};
pub use rows::{locate_project_row, query_project_rows};
pub(crate) use save_destination::SaveDestinations;
pub use save_destination::{
    choose_save_destination, export_definition_file, forget_save_destination,
};
pub use source_access::{choose_import_files, forget_import_file, resolve_file_drop};
pub(crate) use source_access::{dispatch_file_drop, DroppedSources, PickerGrants};
pub use stats::column_stats;
pub use tags::list_project_tags;
pub use themes::save_theme_profile;
pub use time::time_analysis;
pub use view::{load_view_state, save_view_state};

pub use value_validation::validate_condition_values;
