use tauri::{
    menu::{Menu, MenuEvent, MenuItem, PredefinedMenuItem},
    AppHandle, Emitter, LogicalPosition, WebviewWindow,
};

const UNDO: &str = "text-undo";
const REDO: &str = "text-redo";

#[tauri::command]
pub fn show_text_menu(
    window: WebviewWindow,
    x: f64,
    y: f64,
    undo: bool,
    redo: bool,
) -> tauri::Result<()> {
    let menu = Menu::with_items(
        &window,
        &[
            &MenuItem::with_id(&window, UNDO, "Undo", undo, None::<&str>)?,
            &MenuItem::with_id(&window, REDO, "Redo", redo, None::<&str>)?,
            &PredefinedMenuItem::separator(&window)?,
        ],
    )?;
    #[cfg(not(target_os = "linux"))]
    menu.append_items(&[
        &PredefinedMenuItem::cut(&window, None)?,
        &PredefinedMenuItem::copy(&window, None)?,
        &PredefinedMenuItem::paste(&window, None)?,
        &PredefinedMenuItem::select_all(&window, None)?,
    ])?;
    // Tauri's predefined clipboard items require X11 and libxdo on Linux.
    #[cfg(target_os = "linux")]
    for (id, label) in [
        ("Cut", "Cut"),
        ("Copy", "Copy"),
        ("Paste", "Paste"),
        ("SelectAll", "Select All"),
    ] {
        menu.append(&MenuItem::with_id(&window, id, label, true, None::<&str>)?)?;
    }
    window.popup_menu_at(&menu, LogicalPosition::new(x, y))
}

pub fn handle(app: &AppHandle, event: MenuEvent) {
    match event.id().as_ref() {
        id @ (UNDO | REDO) => {
            let _ = app.emit("trivium:text-history", id == REDO);
        }
        #[cfg(target_os = "linux")]
        command @ ("Cut" | "Copy" | "Paste" | "SelectAll") => {
            use tauri::Manager;
            use webkit2gtk::WebViewExt;
            if let Some(window) = app.get_webview_window("main") {
                let command = command.to_owned();
                let _ =
                    window.with_webview(move |view| view.inner().execute_editing_command(&command));
            }
        }
        _ => {}
    }
}

#[cfg(target_os = "macos")]
pub fn install_shortcuts(app: &AppHandle, menu: &Menu<tauri::Wry>) -> tauri::Result<()> {
    use tauri::menu::MenuItemKind;
    for item in menu.items()? {
        let MenuItemKind::Submenu(edit) = item else {
            continue;
        };
        if edit.text()? == "Edit" {
            for (index, id, title, key) in
                [(0, UNDO, "Undo", "Cmd+Z"), (1, REDO, "Redo", "Cmd+Shift+Z")]
            {
                edit.remove_at(index)?;
                edit.insert(&MenuItem::with_id(app, id, title, true, Some(key))?, index)?;
            }
            break;
        }
    }
    Ok(())
}
