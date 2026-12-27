#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")] // hide console window on Windows release builds

mod commands;
#[cfg(any(all(target_os = "windows", debug_assertions), test))]
mod native_test;
mod state;
mod text_menu;

// Re-exported command functions, used by `generate_handler!` via bare
// identifiers: the v2 command macro emits its hidden `__cmd__*` /
// `__tauri_command_name_*` macros with `#[macro_export]`, which places them
// at the crate root — so the handler macros resolve textually here, and a
// module-qualified path (`commands::...`) cannot find them.
use commands::*;

use tauri::Manager;

use crate::state::AppState;

fn main() {
    #[cfg(all(target_os = "windows", debug_assertions))]
    automation_phase("before-builder");
    let context = tauri::generate_context!();
    #[cfg(all(target_os = "windows", debug_assertions))]
    let (context, native_window) =
        native_test::prepare(context).expect("invalid Windows native automation configuration");
    let builder = tauri::Builder::new();
    #[cfg(target_os = "macos")]
    let builder = builder.menu(macos_menu);
    builder
        .on_menu_event(text_menu::handle)
        .manage(CloseState::default())
        .manage(DroppedSources::default())
        .manage(PickerGrants::default())
        .plugin(tauri_plugin_fs::init())
        .plugin(tauri_plugin_dialog::init())
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::DragDrop(event) = event {
                dispatch_file_drop(window, event);
            }
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                if !window.state::<CloseState>().approved() {
                    api.prevent_close();
                    request_app_close(window.app_handle());
                }
            }
        })
        .setup(move |app| {
            #[cfg(all(target_os = "windows", debug_assertions))]
            automation_phase("setup-start");
            let state = AppState::new(app)?;
            #[cfg(all(target_os = "windows", debug_assertions))]
            automation_phase("state-ready");
            app.manage(state);
            #[cfg(all(target_os = "windows", debug_assertions))]
            if let Some(window) = native_window {
                window.create(app)?;
                automation_phase("window-ready");
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            text_menu::show_text_menu,
            list_projects,
            open_projects_folder,
            import_wallpaper,
            load_wallpaper,
            clear_wallpaper,
            read_import_text,
            read_preference,
            write_preference,
            save_theme_profile,
            create_project,
            resolve_file_drop,
            choose_import_files,
            forget_import_file,
            preview_import,
            preview_skipped_records,
            choose_save_destination,
            forget_save_destination,
            export_definition_file,
            export_import_report,
            delete_project,
            project_exists,
            load_column_kinds,
            load_project,
            save_project_description,
            preview_datetime_format,
            save_datetime_format,
            query_project_rows,
            locate_project_row,
            get_cell,
            get_row_cells,
            get_row_time_columns,
            get_comparison_rows,
            cancel_request_jobs,
            cancel_operation_request,
            save_iocs,
            import_iocs,
            export_iocs,
            update_flag,
            export_project,
            list_formats,
            save_format,
            delete_format,
            extract_values,
            column_stats,
            list_project_tags,
            histogram,
            group_tree,
            open_group_csv,
            count_log,
            open_logs_csv,
            open_nearby_csv,
            time_analysis,
            bulk_preview,
            bulk_update,
            bulk_undo,
            save_preset,
            load_preset,
            validate_condition_values,
            load_view_state,
            save_view_state,
            finish_app_close,
            cancel_app_close,
            app_close_requested
        ])
        .build(context)
        .expect("error while building tauri application")
        .run(|app, event| match event {
            tauri::RunEvent::ExitRequested { api, .. } if !app.state::<CloseState>().approved() => {
                api.prevent_exit();
                request_app_close(app);
            }
            tauri::RunEvent::Exit => {
                trivium_engine::ops::projects::discard_owned_results(
                    &app.state::<AppState>().projects,
                );
            }
            _ => {}
        });
}

#[cfg(target_os = "macos")]
fn macos_menu(app: &tauri::AppHandle) -> tauri::Result<tauri::menu::Menu<tauri::Wry>> {
    use tauri::menu::{Menu, MenuItem, MenuItemKind, PredefinedMenuItem};

    // AppKit's predefined Quit bypasses the window close and save checks.
    let menu = Menu::default(app)?;
    text_menu::install_shortcuts(app, &menu)?;
    let title = PredefinedMenuItem::quit(app, None)?.text()?;
    if let Some(MenuItemKind::Submenu(application)) = menu.items()?.first() {
        for item in application.items()? {
            let MenuItemKind::Predefined(item) = item else {
                continue;
            };
            if item.text()? == title {
                let quit = MenuItem::new(app, title, true, Some("Cmd+Q"))?;
                application.remove(&item)?;
                application.append(&quit)?;
                let id = quit.id().clone();
                app.on_menu_event(move |app, event| {
                    if event.id == id {
                        request_app_close(app);
                    }
                });
                break;
            }
        }
    }
    Ok(menu)
}

// Fixed phase names only; no case paths, values or environment contents.
#[cfg(all(target_os = "windows", debug_assertions))]
fn automation_phase(phase: &'static str) {
    if std::env::var("TAURI_WEBVIEW_AUTOMATION").as_deref() == Ok("true") {
        eprintln!("[trivium-native] {phase}");
    }
}
