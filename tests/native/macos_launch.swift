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

let bundle = URL(fileURLWithPath: CommandLine.arguments[1]).resolvingSymlinksInPath()
let deadline = Date().addingTimeInterval(30)
var app: NSRunningApplication?
var visibleSince: Date?

while Date() < deadline {
    RunLoop.current.run(until: Date().addingTimeInterval(0.5))
    if app == nil {
        app = NSWorkspace.shared.runningApplications.first {
            $0.bundleURL?.resolvingSymlinksInPath().path == bundle.path
        }
    }
    guard let running = app else { continue }
    if running.isTerminated { break }
    if hasWindow(running.processIdentifier) {
        let start = visibleSince ?? Date()
        visibleSince = start
        if Date().timeIntervalSince(start) >= 2 {
            print("Trivium opened a window from the packaged app.")
            running.terminate()
            exit(0)
        }
    } else {
        visibleSince = nil
    }
}
app?.terminate()
print(app == nil ? "::error::Trivium did not start" : "::error::Trivium did not keep a visible window open")
exit(1)
