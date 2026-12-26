# Contributing

Small changes are welcome. Adjusting a [color theme](definitions/themes), fixing a bug, or clarifying an example in the [README](README.md) is a good way to start.

For larger changes, such as a new workflow or a change to a file format or the CLI protocol, please [open an issue](https://github.com/sumeshi/trivium/issues) first. Describe the problem and your proposed approach.

## Run the desktop app

Branch from `develop` and open the repository in the [Dev Container](.devcontainer/devcontainer.json) under WSL with WSLg. Run these commands from the repository root.

```sh
npm ci
npm run tauri dev
```

## Add or adjust a theme

Edit a JSON file in [definitions/themes](definitions/themes) or copy one for a new theme. Give a new theme its own name and match its `id` to the filename without `.json`. See [src/app.css](src/app.css) for the role of each color.

After editing a theme or the [base palette](definitions/theme-base.json), run `npm run definitions:generate`. Commit the JSON and the generated CSS and TypeScript files in [src/lib/appearance](src/lib/appearance).

## Check your changes

Run the checks for the areas you changed. See the [CI workflow](.github/workflows/ci.yml) for the remaining checks.

| Area | Checks |
| --- | --- |
| [Interface](src) | `npm run lint`, `npm run lint:test`, `npm run test:ui`, `npm run build` |
| Themes | `npm run definitions:check` |
| Shared Rust types and constants | `npm run contracts:check` |
| [Desktop integration](src-tauri) | `cargo check --locked -p trivium-desktop` |
| [Engine and CLI](crates/engine) | `cargo fmt --all -- --check`, `cargo clippy --locked -p trivium-engine --all-targets -- -D warnings`, `cargo test --locked -p trivium-engine` |

When shared Rust types or constants change, run `npm run contracts:generate` and commit the updated [TypeScript definitions](src/lib/generated/engine.ts).

<details>
<summary>Updating third-party notices</summary>

Regenerate the notices when any of these inputs change.

- Any `Cargo.toml`, `Cargo.lock`, or `rust-toolchain.toml`
- `package.json` or `package-lock.json`
- `scripts/license_overrides.json` or `scripts/third_party_licenses.py`

```sh
npm ci
cargo fetch --locked
python3 scripts/third_party_licenses.py
python3 scripts/third_party_licenses.py --check
```

Commit [THIRD_PARTY_LICENSES.txt](THIRD_PARTY_LICENSES.txt). The check uses the fetched dependencies and the pinned toolchain’s `rust-docs` component.

</details>

## Before opening a pull request

- Review the [design principles](DESIGN.md). Reuse [shared controls](src/lib/components) and check keyboard navigation.
- For log operations, check filters, hidden columns, and selections beyond the visible rows. **Select all** covers the entire filtered result.
- For performance changes, share before and after measurements for the same workload. Include the relevant row, column, and tab counts.
- Match major and minor app versions for projects, presets, and CLI requests. Validate themes, patterns, and preferences by content.
- Update the [README](README.md) for desktop features and [CLI.md](CLI.md) for automation. Match the size of existing [screenshots](assets/screenshots).

Open the pull request against `develop`. Describe what changed, why, and how you checked it.
