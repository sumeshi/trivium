# Contributing

Everyone is welcome to contribute. Adding a [color theme](definitions/themes), fixing a bug, or improving the README is a good way to start.

For larger changes, please open an issue first so we can discuss the proposal.

## Development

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

## Before opening a pull request

Use the [design principles](DESIGN.md) to review your change and run the relevant checks above.

- For log operations, check active filters, selections, and hidden columns. **Select all** must include every matching row, even those outside the viewport.
- For performance changes, try large logs, wide tables, and many open files. Keep previews small.
- For UI changes, reuse the [shared components](src/lib/components), including column pickers, and follow the [color guidelines](src/app.css).
- Document desktop features in the [README](README.md) and automation in [CLI.md](CLI.md).

Open your pull request against `develop` and briefly describe what changed and how you checked it.
