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

| Area | Checks (from repository root) |
| --- | --- |
| [Interface](src) | `npm run lint`, `npm run lint:test`, `npm run test:ui`, `npm run build` |
| Contracts and themes | `npm run contracts:check`, `npm run definitions:check` |
| Desktop integration | `cargo check --locked -p trivium-desktop` |
| Log processing and CLI | `cargo fmt --all -- --check`, `cargo clippy --locked -p trivium-engine --all-targets -- -D warnings`, `cargo test --locked -p trivium-engine` |
| Project and release metadata | `python3 tests/check_build_identity.py`, `python3 -m unittest discover -s tests -p '*_test.py'`, `python3 scripts/third_party_licenses.py --check`, `bash scripts/check_rust_size.sh` |

After editing `definitions/themes/*.json`, run `npm run definitions:generate` and commit the generated catalog.

After changing exported types, run `npm run contracts:generate` and commit the generated TypeScript.

After changing dependencies, toolchain settings, any `Cargo.toml`, `Cargo.lock`, `package.json`, `package-lock.json`, `rust-toolchain.toml`, `scripts/license_overrides.json`, or `scripts/third_party_licenses.py`, run `npm ci`, `cargo fetch --locked`, and `python3 scripts/third_party_licenses.py`. Commit the updated notices. `--check` regenerates the notices in memory from those fetched dependencies and requires the `rust-docs` component.

Desktop icons use [the icon source](assets/branding/icon-source.png). Keep [README screenshots](assets/screenshots) at a consistent size.

## Before opening a pull request

Use the [design principles](DESIGN.md) to review your change and run the relevant checks above. Update the principles when a shared design decision changes.

- For log operations, check active filters, selections, and hidden columns. **Select all** must include every matching row, even those outside the viewport.
- For performance changes, try large logs, wide tables, and many open files. Keep previews small.
- For UI changes, reuse the [shared components](src/lib/components), including column pickers, and follow the [color guidelines](src/app.css).
- Document desktop features in the [README](README.md) and automation in [CLI.md](CLI.md).

Open your pull request against `develop` and briefly describe what changed and how you checked it.
