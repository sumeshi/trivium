"""Select fixture files through the application's own native file dialog."""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import time

from row_navigation import wait_for
from runtime import PickerStep, PickerTimeout


OPEN_TITLE = "Trivium native permission open"


@contextmanager
def _window_discovery():
    # The X server can retire a GTK child between XQueryTree and XGetProperty.
    # Keep inspecting only live, verified windows. Preserve all other errors.
    from ctypes import CDLL, CFUNCTYPE, POINTER, Structure, c_int, c_ubyte, c_ulong, c_void_p

    class XError(Structure):
        _fields_ = [("type", c_int), ("display", c_void_p), ("resource", c_ulong), ("serial", c_ulong),
                    ("code", c_ubyte), ("request", c_ubyte), ("minor", c_ubyte)]

    gtk = CDLL("libgtk-3.so.0")
    gtk.gtk_init_check.argtypes, gtk.gtk_init_check.restype = [c_void_p, c_void_p], c_int
    assert gtk.gtk_init_check(None, None), "GTK must use the owned Xvfb display"
    x11 = CDLL("libX11.so.6")
    x11.XSetErrorHandler.argtypes, x11.XSetErrorHandler.restype = [c_void_p], c_void_p
    errors = []
    @CFUNCTYPE(c_int, c_void_p, POINTER(XError))
    def record(_, event):
        if event.contents.code != 3:  # BadWindow means discovery must try another live XID.
            errors.append((event.contents.code, event.contents.request))
        return 0

    previous = x11.XSetErrorHandler(record)
    try:
        yield
    finally:
        x11.XSetErrorHandler(previous)
    assert not errors, f"Unexpected X11 file chooser error: {errors}"


class _OwnedDialog:
    def __init__(self, main: int, pid: int, title: str):
        # Keeping X11 imports here lets Windows import the enclosing test suite.
        from ctypes import (CDLL, POINTER, Structure, c_char_p, c_int, c_long,
                            c_ubyte, c_uint, c_ulong, c_void_p)
        from runtime import _x11_open

        class Attributes(Structure):
            _fields_ = [(name, kind) for name, kind in (
                ("x", c_int), ("y", c_int), ("width", c_int), ("height", c_int),
                ("border_width", c_int), ("depth", c_int), ("visual", c_void_p),
                ("root", c_ulong), ("window_class", c_int), ("bit_gravity", c_int),
                ("win_gravity", c_int), ("backing_store", c_int), ("backing_planes", c_ulong),
                ("backing_pixel", c_ulong), ("save_under", c_int), ("colormap", c_ulong),
                ("map_installed", c_int), ("map_state", c_int), ("all_event_masks", c_long),
                ("your_event_mask", c_long), ("do_not_propagate_mask", c_long),
                ("override_redirect", c_int), ("screen", c_void_p))]

        self.main, self.pid, self.title = main, pid, title.encode("ascii")
        self.x11, self.display = _x11_open()
        self.xtest = CDLL("libXtst.so.6")
        self.Attributes = Attributes
        signatures = {
            "XFetchName": ([c_void_p, c_ulong, POINTER(c_void_p)], c_int),
            "XGetTransientForHint": ([c_void_p, c_ulong, POINTER(c_ulong)], c_int),
            "XGetInputFocus": ([c_void_p, POINTER(c_ulong), POINTER(c_int)], c_int),
            "XSetInputFocus": ([c_void_p, c_ulong, c_int, c_ulong], c_int),
            "XRaiseWindow": ([c_void_p, c_ulong], c_int),
            "XGetWindowAttributes": ([c_void_p, c_ulong, POINTER(Attributes)], c_int),
            "XKeysymToKeycode": ([c_void_p, c_ulong], c_ubyte),
            "XkbKeycodeToKeysym": ([c_void_p, c_ubyte, c_int, c_int], c_ulong),
            "XGetWindowProperty": ([c_void_p, c_ulong, c_ulong, c_long, c_long, c_int,
                c_ulong, POINTER(c_ulong), POINTER(c_int), POINTER(c_ulong), POINTER(c_ulong),
                POINTER(POINTER(c_ubyte))], c_int),
        }
        for name, (arguments, result) in signatures.items():
            function = getattr(self.x11, name)
            function.argtypes, function.restype = arguments, result
        self.xtest.XTestFakeKeyEvent.argtypes = [c_void_p, c_uint, c_int, c_ulong]
        self.xtest.XTestFakeKeyEvent.restype = c_int
        self.pid_atom = self.x11.XInternAtom(self.display, b"_NET_WM_PID", 1)
        assert self.pid_atom, "The owned GTK process must identify its windows"
        self.window = None
        self.discovery = {}

    def close(self):
        self.x11.XCloseDisplay(self.display)

    def _pid(self, window: int) -> int | None:
        from ctypes import POINTER, byref, c_int, c_ubyte, c_ulong, cast
        data, actual, kind, count, remaining = POINTER(c_ubyte)(), c_ulong(), c_int(), c_ulong(), c_ulong()
        try:
            status = self.x11.XGetWindowProperty(self.display, window, self.pid_atom, 0, 1, 0, 0,
                byref(actual), byref(kind), byref(count), byref(remaining), byref(data))
            return int(cast(data, POINTER(c_ulong))[0]) if status == 0 and kind.value == 32 and count.value == 1 and data else None
        finally:
            if data:
                self.x11.XFree(data)

    def _valid_parent(self, window: int) -> bool:
        from ctypes import byref, c_ulong
        for depth in range(8):
            parent = c_ulong()
            if not self.x11.XGetTransientForHint(self.display, window, byref(parent)):
                # Pinned rfd's GTK file-dialog constructor always passes a
                # null parent, even when Tauri supplies a Save parent. An
                # existing hint must still lead to the owned main window.
                return depth == 0
            if parent.value == self.main:
                return True
            if not parent.value or parent.value == window or self._pid(parent.value) != self.pid:
                return False
            window = parent.value
        return False

    def find(self) -> int | None:
        from ctypes import byref, c_char_p, c_void_p, cast
        from runtime import _x11_children
        matches = []
        counts = {"named": 0, "owned": 0, "valid_parent": 0, "viewable": 0}
        for window in _x11_children(self.x11, self.display):
            name = c_void_p()
            if not self.x11.XFetchName(self.display, window, byref(name)) or not name:
                continue
            try:
                named = cast(name, c_char_p).value == self.title
            finally:
                self.x11.XFree(name)
            if not named:
                continue
            counts["named"] += 1
            if self._pid(window) != self.pid:
                continue
            counts["owned"] += 1
            if not self._valid_parent(window):
                continue
            counts["valid_parent"] += 1
            attrs = self.Attributes()
            if self.x11.XGetWindowAttributes(self.display, window, byref(attrs)) and attrs.map_state == 2:
                counts["viewable"] += 1
                matches.append(window)
        self.discovery = counts
        assert len(matches) <= 1, "The native chooser must be the one owned modal window"
        return matches[0] if matches else None

    def _inside(self, window: int, ancestor: int) -> bool:
        from ctypes import POINTER, byref, c_uint, c_ulong
        for _ in range(16):
            if window == ancestor:
                return True
            if window in (0, 1):
                return False
            parent, root, count, children = c_ulong(), c_ulong(), c_uint(), POINTER(c_ulong)()
            try:
                if not self.x11.XQueryTree(self.display, window, byref(root), byref(parent), byref(children), byref(count)):
                    return False
                if parent.value == window or parent.value == root.value:
                    return False
                window = parent.value
            finally:
                if children:
                    self.x11.XFree(children)
        return False

    def _focus(self) -> int:
        from ctypes import byref, c_int, c_ulong
        window, revert = c_ulong(), c_int()
        self.x11.XGetInputFocus(self.display, byref(window), byref(revert))
        return window.value

    def activate(self) -> None:
        assert self.window and self.find() == self.window, "Only the owned native chooser may receive focus"
        # The isolated Xvfb session can leave focus on a GTK auxiliary window
        # after Open closes. Activate only the verified chooser, then require
        # focus to reach it before sending any key (and before every key).
        self.x11.XRaiseWindow(self.display, self.window)
        self.x11.XSetInputFocus(self.display, self.window, 2, 0)
        self.x11.XSync(self.display, 0)
        self.check_focus()

    def check_focus(self) -> None:
        assert self.window and self.find() == self.window and self._inside(self._focus(), self.window), \
            "The owned native chooser must retain keyboard focus"

    def _emit(self, code: int, pressed: bool) -> None:
        assert code and self.xtest.XTestFakeKeyEvent(self.display, code, int(pressed), 0), "Native chooser keyboard event failed"

    def _key(self, keysym: int) -> None:
        self.check_focus()
        code = self.x11.XKeysymToKeycode(self.display, keysym)
        assert code, "The selected X11 keyboard must support the fixture character"
        base = self.x11.XkbKeycodeToKeysym(self.display, code, 0, 0)
        shifted = self.x11.XkbKeycodeToKeysym(self.display, code, 0, 1)
        shift = self.x11.XKeysymToKeycode(self.display, 0xFFE1)
        needs_shift = base != keysym
        assert not needs_shift or shifted == keysym, "The fixture path must use the active ASCII keyboard layout"
        try:
            if needs_shift:
                self._emit(shift, True)
            self._emit(code, True)
            self._emit(code, False)
        finally:
            if needs_shift:
                self._emit(shift, False)
        self.x11.XSync(self.display, 0)

    def _control(self, letter: str) -> None:
        self.check_focus()
        control = self.x11.XKeysymToKeycode(self.display, 0xFFE3)
        try:
            self._emit(control, True)
            self._key(ord(letter))
        finally:
            self._emit(control, False)
            self.x11.XSync(self.display, 0)

    def enter_path(self, path: str) -> None:
        # Let the chooser receive Unicode filenames through the isolated Xvfb
        # clipboard. Wait for the GTK selection request before submitting.
        from ctypes import (CDLL, CFUNCTYPE, POINTER, Structure, c_char_p,
                            c_int, c_uint, c_void_p)
        gtk, gdk = CDLL("libgtk-3.so.0"), CDLL("libgdk-3.so.0")
        class Target(Structure):
            _fields_ = [("name", c_char_p), ("flags", c_uint), ("info", c_uint)]
        provide = CFUNCTYPE(None, c_void_p, c_void_p, c_uint, c_void_p)
        gdk.gdk_atom_intern_static_string.argtypes, gdk.gdk_atom_intern_static_string.restype = [c_char_p], c_void_p
        gtk.gtk_clipboard_get.argtypes, gtk.gtk_clipboard_get.restype = [c_void_p], c_void_p
        gtk.gtk_clipboard_set_with_data.argtypes = [c_void_p, POINTER(Target), c_uint, provide, c_void_p, c_void_p]
        gtk.gtk_selection_data_set_text.argtypes = [c_void_p, c_char_p, c_int]
        gtk.gtk_clipboard_clear.argtypes = [c_void_p]
        gdk.gdk_display_get_default.restype = c_void_p
        gdk.gdk_display_sync.argtypes = [c_void_p]
        clip = gtk.gtk_clipboard_get(gdk.gdk_atom_intern_static_string(b"CLIPBOARD"))
        text = path.encode("utf-8")
        supplied = False
        @provide
        def transfer(_, data, info, unused):
            nonlocal supplied
            supplied = bool(gtk.gtk_selection_data_set_text(data, text, len(text)))

        targets = (Target * 2)(Target(b"UTF8_STRING", 0, 0), Target(b"text/plain;charset=utf-8", 0, 0))
        assert gtk.gtk_clipboard_set_with_data(clip, targets, len(targets), transfer, None, None)
        try:
            self._control("l")
            self._control("a")
            self._control("v")
            def pasted():
                while gtk.gtk_events_pending():
                    gtk.gtk_main_iteration_do(False)
                return supplied
            wait_for(pasted, bool, PickerStep.PASTE, 10)
            gdk.gdk_display_sync(gdk.gdk_display_get_default())
            self._key(0xFF0D)
        finally:
            gtk.gtk_clipboard_clear(clip)

    def accept_replacement(self) -> bool:
        from ctypes import byref, c_ulong
        from runtime import _x11_children
        for child in _x11_children(self.x11, self.display):
            parent = c_ulong()
            if (not self.x11.XGetTransientForHint(self.display, child, byref(parent))
                    or parent.value != self.window or self._pid(child) != self.pid):
                continue
            attrs = self.Attributes()
            if not self.x11.XGetWindowAttributes(self.display, child, byref(attrs)) or attrs.map_state != 2:
                continue
            self.x11.XSetInputFocus(self.display, child, 2, 0)
            self.x11.XSync(self.display, 0)
            assert self._inside(self._focus(), child), "Only the chooser's own replacement prompt may receive keys"
            alt = self.x11.XKeysymToKeycode(self.display, 0xFFE9)
            replace = self.x11.XKeysymToKeycode(self.display, ord("r"))
            try:
                self._emit(alt, True)
                self._emit(replace, True)
                self._emit(replace, False)
            finally:
                self._emit(alt, False)
                self.x11.XSync(self.display, 0)
            return True
        return False


def _set_windows_save_filename(dialog: int, pid: int, path: Path) -> None:
    shell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    command = [str(shell), "-NoProfile", "-NonInteractive", "-STA", "-File",
               str(Path(__file__).with_name("set_save_filename.ps1")), str(dialog), str(pid), str(path)]
    try:
        completed = subprocess.run(command, capture_output=True, timeout=20,
                                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    except subprocess.TimeoutExpired:
        raise PickerTimeout(PickerStep.FILENAME, {}) from None
    if completed.returncode == 4:
        raise PickerTimeout(PickerStep.FILENAME, json.loads(completed.stdout))
    assert completed.returncode == 0, "The owned Save dialog must accept and report the exact fixture filename"


def _accept_windows_file(application, title: str, path: Path, save: bool, result) -> None:
    from ctypes import byref, create_unicode_buffer, cast, c_void_p, c_ssize_t
    from ctypes.wintypes import BOOL, DWORD, HWND, INT, LPARAM, UINT, WPARAM
    from runtime import _windows_main_window, _windows_user32
    pid = application.process.pid
    main = _windows_main_window(pid)
    user, callback = _windows_user32()
    user.GetDlgItem.argtypes, user.GetDlgItem.restype = [HWND, INT], HWND
    user.GetDlgCtrlID.argtypes, user.GetDlgCtrlID.restype = [HWND], INT
    user.GetParent.argtypes, user.GetParent.restype = [HWND], HWND
    user.EnumChildWindows.argtypes, user.EnumChildWindows.restype = [HWND, callback, LPARAM], BOOL
    user.SendMessageW.argtypes, user.SendMessageW.restype = [HWND, UINT, WPARAM, LPARAM], c_ssize_t

    def owned(window, parent):
        proc = DWORD()
        user.GetWindowThreadProcessId(window, byref(proc))
        return proc.value == pid and user.GetWindow(window, 4) == parent and user.IsWindowVisible(window)

    def dialog_ready():
        state = {"processDialogs": 0, "ownedDialogs": 0, "titleMatches": 0, "okButtons": 0}
        matches = []
        @callback
        def visit(window, _):
            proc, name = DWORD(), create_unicode_buffer(64)
            user.GetWindowThreadProcessId(window, byref(proc))
            if proc.value != pid or not user.IsWindowVisible(window):
                return True
            user.GetClassNameW(window, name, len(name))
            if name.value != "#32770":
                return True
            state["processDialogs"] += 1
            if user.GetWindow(window, 4) != main:
                return True
            state["ownedDialogs"] += 1
            user.GetWindowTextW(window, name, len(name))
            if name.value == title:
                state["titleMatches"] += 1
                if user.GetDlgItem(window, 1):
                    state["okButtons"] += 1
                    matches.append(window)
            return True
        user.EnumWindows(visit, 0)
        return {**state, "window": matches[0] if len(matches) == 1 else None}

    dialog = wait_for(dialog_ready, lambda found: found["window"], PickerStep.WINDOWS_DIALOG, 15)["window"]
    def filename_edit():
        edits = []
        @callback
        def visit(child, _):
            name = create_unicode_buffer(64)
            user.GetClassNameW(child, name, len(name))
            if name.value == "Edit" and user.IsWindowVisible(child):
                ancestor = child
                while ancestor and ancestor != dialog:
                    # The common file dialog's filename ComboBox or edt1.
                    if user.GetDlgCtrlID(ancestor) in (1148, 1152):
                        edits.append(child)
                        break
                    ancestor = user.GetParent(ancestor)
            return True
        user.EnumChildWindows(dialog, visit, 0)
        return {"filenameFields": len(edits), "edit": edits[0] if len(edits) == 1 else None}
    if save:
        _set_windows_save_filename(dialog, pid, path)
    else:
        edit = wait_for(filename_edit, lambda found: found["edit"], PickerStep.FILENAME, 15)["edit"]
        text = create_unicode_buffer(str(path))
        assert user.SendMessageW(edit, 0x000C, 0, cast(text, c_void_p).value), "Set the fixture's full filename"
        entered = create_unicode_buffer(len(text))
        user.SendMessageW(edit, 0x000D, len(entered), cast(entered, c_void_p).value)
        assert entered.value == str(path), "The owned filename field must contain the exact fixture path"
    assert user.PostMessageW(user.GetDlgItem(dialog, 1), 0x00F5, 0, 0), "Submit this owned file chooser"
    if save and path.exists():
        def confirm():
            if result()["done"]:
                return True
            buttons = []
            @callback
            def visit(window, _):
                if owned(window, dialog):
                    yes = user.GetDlgItem(window, 6)  # IDYES
                    if yes:
                        buttons.append(yes)
                return True
            user.EnumWindows(visit, 0)
            if len(buttons) == 1:
                return bool(user.PostMessageW(buttons[0], 0x00F5, 0, 0))
            return False
        wait_for(confirm, bool, PickerStep.REPLACE, 15)


_SAVE_TITLES = {"theme": "Export theme", "pattern": "Export pattern", "iocs": "Export IOC rules",
                "preset": "Save preset", "importReport": "Export import report", "project": "Export CSV"}


def _choose(web, path: Path, kind=None, project_id=None) -> str:
    from runtime import IPC_COMMAND_JS
    path = Path(path).resolve()
    save = kind is not None
    assert path.parent.is_dir() and (save or path.is_file()), "Only select owned fixture files"
    title = _SAVE_TITLES[kind] if save else OPEN_TITLE
    if save:
        command = "choose_save_destination"
        args = {"kind": kind, "projectId": project_id, "suggestedName": path.name}
    else:
        command = "plugin:dialog|open"
        args = {"options": {"title": title, "defaultPath": str(path.parent),
                            "multiple": False, "directory": False}}
    web.script("""
      const command=arguments[0],args=arguments[1],state=window.__nativePermissionPicker={done:false};
      const previous=window.fetch,native=window.__nativePickerFetch??previous;
      function dispatch(input,options,...rest){
    """ + IPC_COMMAND_JS + """
        return (name===command?native:previous).call(window,input,options,...rest);
      }
      window.fetch=dispatch;
      window.__TAURI_INTERNALS__.invoke(command,args)
        .then(value=>Object.assign(state,{done:true,value}),error=>Object.assign(state,{done:true,error:String(error)}))
        .finally(()=>{if(window.fetch===dispatch)window.fetch=previous;});
    """, command, args)

    def result():
        state = web.script("return window.__nativePermissionPicker;")
        assert not state.get("error"), "The native file chooser request was rejected"
        return state

    if os.name == "nt":
        _accept_windows_file(web.application, title, path, save, result)
    else:
        with _window_discovery():
            from runtime import _x11_window
            main, pid = _x11_window()
            chooser = _OwnedDialog(main, pid, title)
            try:
                chooser.window = wait_for(chooser.find, bool, PickerStep.GTK_DIALOG, 15)
                chooser.activate()
                chooser.enter_path(str(path))
                if save:
                    deadline = time.monotonic() + 1
                    while not result()["done"] and time.monotonic() < deadline:
                        if path.is_file() and chooser.accept_replacement():
                            break
                        time.sleep(.05)
                    else:
                        if not result()["done"] and chooser.find() == chooser.window and chooser._inside(chooser._focus(), chooser.window):
                            chooser._key(0xFF0D)
                    if path.is_file():
                        wait_for(lambda: result()["done"] or chooser.accept_replacement(), bool,
                                 PickerStep.REPLACE, 15)
            finally:
                chooser.close()
    state = wait_for(result, lambda state: state["done"], PickerStep.RETURN, 15)
    assert isinstance(state.get("value"), str) and Path(state["value"]).resolve() == path, \
        "The actual file chooser must select only the requested fixture"
    return state["value"]


def approve_test_input(web, path: Path) -> str:
    path = Path(path).resolve()
    assert path.is_file(), "Only an existing fixture can be chosen for input"
    key = (web.session, path)
    cache = getattr(web, "_approved_input_files", set())
    if key not in cache:
        _choose(web, path)
        cache.add(key)
        web._approved_input_files = cache
    return str(path)


def approve_test_output(web, path: Path, kind: str, project_id=None) -> str:
    # The export consumes the native grant even when multiple exports target the same file.
    return _choose(web, path, kind, project_id)
