# Contributing to Trivium

Everyone is welcome to contribute. Try adding a [color theme](definitions/themes), fixing a bug, or improving the README.

For larger changes, please [open an issue](https://github.com/sumeshi/trivium/issues) first so we can discuss whether the proposal fits Trivium.

## Development

Start from `develop` and reopen the repository in the [Dev Container](.devcontainer/devcontainer.json). The container is configured for WSLg.

Launch the desktop app from the repository root.

```sh
npm ci
npm run tauri dev
```

| Area | Location | Checks |
| --- | --- | --- |
| Interface and shared components | [src/](src) | `npm run lint`, `npm run test:ui` |
| Desktop integration | [src-tauri/](src-tauri) | `cargo check --locked -p trivium-desktop` |
| Log processing and CLI | [crates/engine/](crates/engine) | `cargo test --locked -p trivium-engine` |

## Design principles

Trivium is a lightweight log viewer for incident response. Keep results accurate and the interface responsive.

### Investigation

- Make each action's scope clear. Respect filters, selections, and hidden columns. **Select all** must include every matching row, even those outside the viewport.
- Preserve values and precision. Distinguish missing values from empty strings and literal text. Never silently drop data or show stale results.
- Distinguish temporary views from saved work. Show what users are about to delete or replace before they confirm.

### Interface

- Fit features into existing workflows. Reuse [shared components](src/lib/components) so buttons, icons, menus, dialogs, and column pickers look and behave consistently.
- Follow the [color guidelines](src/app.css) across themes. Use consistent spacing and typography. Keep controls in place as selections change.
- Use concise English. Describe empty states plainly and put optional help in tooltips.

### Code and performance

- Give each piece of state one owner. Derive values where possible and define shared rules, validation, and limits once.
- Use abstractions only when they clarify responsibilities. Keep distinct behaviors separate. Remove obsolete code, dependencies, and compatibility workarounds.
- Write code and comments in English. Use clear names and reserve comments for non-obvious decisions.
- Avoid repeated work and keep previews small. Measure performance with large logs, wide tables, and many open files before setting limits on analysis.

### Tests and review

- Test observable behavior and important edge cases. Share cases for common rules. Avoid duplicate tests and assertions tied to implementation details.
- When bugs recur, revisit the design. Fix the root cause, check other affected workflows, and add a regression test.
- Support review findings with evidence and explain the impact.

### Documentation

Keep all general user guidance in the [README](README.md). Describe capabilities in plain English, with screenshots where helpful. Omit implementation details, development history, and obvious steps. Keep automation in [CLI.md](CLI.md) and contributor guidance here.
