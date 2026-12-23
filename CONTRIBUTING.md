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

After updating `Cargo.lock`, `package-lock.json`, a workspace `Cargo.toml`, `scripts/license_overrides.json`, or `rust-toolchain.toml`, refresh `THIRD_PARTY_LICENSES.txt` with `python3 scripts/third_party_licenses.py` and commit it. Run `npm ci` and `cargo fetch --locked` first so dependency license files are present. The pinned Rust toolchain includes the `rust-docs` component for the Rust standard library copyright notice.

## Before opening a pull request

Use the [design principles](DESIGN.md) to review your change and run the relevant checks above.

- For log operations, check active filters, selections, and hidden columns. **Select all** must include every matching row, even those outside the viewport.
- For performance changes, try large logs, wide tables, and many open files. Keep previews small.
- For UI changes, reuse the [shared components](src/lib/components), including column pickers, and follow the [color guidelines](src/app.css).
- Document desktop features in the [README](README.md) and automation in [CLI.md](CLI.md).

Open your pull request against `develop` and briefly describe what changed and how you checked it.
