# Contributing

Everyone is welcome to contribute. Small fixes and documentation improvements are a good place to start. For larger changes, please open an issue first to discuss the proposal.

## Design principles

### Code and performance

- Give each piece of state one owner. Derive values where possible and define shared rules, validation, and limits once.
- Use abstractions only when they clarify responsibilities. Keep distinct behaviors separate. Remove obsolete code, dependencies, and compatibility workarounds.
- Write code and comments in English. Use clear names and reserve comments for non-obvious decisions.
- Avoid repeated work. Measure performance under realistic workloads before optimizing or imposing limits.

### Data integrity

- Preserve values and precision. Distinguish missing values from empty strings and literal text. Never silently drop data or show stale results.
- Distinguish temporary data from saved work. Show what users are about to delete or replace before they confirm.

### Interface

- Fit features into existing workflows. Make each action's scope clear.
- Reuse shared components so buttons, icons, menus, and dialogs look and behave consistently.
- Assign colors by purpose across themes. Use consistent spacing and typography. Keep controls in place as selections change.
- Use concise English. Describe empty states plainly and put optional help in tooltips.

### Tests and review

- Test observable behavior and important edge cases. Share cases for common rules. Avoid duplicate tests and assertions tied to implementation details.
- When bugs recur, revisit the design. Fix the root cause, check other affected workflows, and add a regression test.
- Support review findings with evidence and explain the impact.

### Documentation

Keep general user guidance in the [README](README.md) and contributor guidance here. Describe capabilities in plain English, with screenshots where helpful. Omit implementation details, development history, and obvious steps from the README.

## Project specifics

- Respect active filters, selections, and hidden columns when working with logs. **Select all** must include every matching row, even those outside the viewport.
- Keep previews small. Check responsiveness with large logs, wide tables, and many open files.
- Use the [shared components](src/lib/components), including column pickers, and follow the [color guidelines](src/app.css). Adding a [color theme](definitions/themes) is a welcome first contribution.
- Document automation in [CLI.md](CLI.md).

### Development

Start from `develop` and reopen the repository in the [Dev Container](.devcontainer/devcontainer.json). The container is configured for WSLg.

Launch the desktop app from the repository root.

```sh
npm ci
npm run tauri dev
```

| Area | Working directory | Checks |
| --- | --- | --- |
| [Interface](src) | Repository root | `npm run lint`, `npm run test:ui` |
| Desktop integration | [src-tauri/](src-tauri) | `cargo check --locked` |
| Log processing and CLI | [crates/engine/](crates/engine) | `cargo test --locked` |
