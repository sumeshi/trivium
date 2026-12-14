import AppKit
import CoreGraphics

func hasWindow(_ pid: pid_t) -> Bool {
    let windows = CGWindowListCopyWindowInfo(.optionOnScreenOnly, kCGNullWindowID) as? [[String: Any]]
    return windows?.contains { window in
        guard window[kCGWindowOwnerPID as String] as? pid_t == pid,
              window[kCGWindowLayer as String] as? Int == 0,
              let bounds = window[kCGWindowBounds as String] as? [String: Double] else { return false }
        return (bounds["Width"] ?? 0) > 300 && (bounds["Height"] ?? 0) > 200
    } ?? false
}

let bundle = URL(fileURLWithPath: CommandLine.arguments[1])
let config = NSWorkspace.OpenConfiguration()
config.createsNewApplicationInstance = true
let app = try await NSWorkspace.shared.openApplication(at: bundle, configuration: config)
defer { app.terminate() }

for _ in 0..<60 {
    if app.isTerminated { break }
    if app.isFinishedLaunching && hasWindow(app.processIdentifier) { break }
    try await Task.sleep(nanoseconds: 500_000_000)
}
try await Task.sleep(nanoseconds: 2_000_000_000)
guard !app.isTerminated && app.isFinishedLaunching && hasWindow(app.processIdentifier) else {
    fatalError("Trivium did not keep a visible window open")
}
print("Trivium opened a window from the packaged app.")
