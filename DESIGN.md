# Design principles

## Code and performance

- Give each piece of state one owner. Derive values where possible and define shared rules, validation, and limits once.
- Use abstractions only when they clarify responsibilities. Keep distinct behaviors separate. Remove obsolete code, dependencies, and compatibility workarounds.
- Write code and comments in English. Use clear names and reserve comments for non-obvious decisions.
- Avoid repeated work. Measure performance under realistic workloads before optimizing or imposing limits. Budget caches by memory use when item sizes vary. Keep reads independent of permission to save derived caches.

## Data integrity

- Preserve values and precision. Distinguish missing values from empty strings and literal text. Never silently drop data or present stale results as current.
- Preserve editable structure in saved work and history. Simplify expressions only for execution and result comparison.
- Put integrity checks in the shared operation so every caller gets them. Recheck inputs before publishing results or committing changes. Defer irreversible cleanup until the operation is final.
- Distinguish temporary data from saved work. Show what users are about to delete or replace before they confirm. Block replacement if the original files cannot be verified. Identity checks must preserve active locks.
- Keep previews small. Show the readable prefix and explain where parsing stopped. Leave recovery to an explicit import option. Check against the version the user reviewed. Background checks must never replace that version.
- Distinguish a rejected request from a failed write. Explain rejections at the point of action. Keep actual write failures visible through retry and close.

## Compatibility

- Version only data and interfaces that depend on a release. Use the application version and one shared check at the boundary. Match major and minor versions across patch releases.
- Validate simple settings, themes, and pattern files by their contents. Keep them free of version numbers.
- Reject incompatible data before use. Report the reason and preserve the original. Ignore invalid settings as a unit and use defaults. One bad file must not disable unrelated items.
- Remove obsolete readers, migrations, fixtures, and tests when support ends. Keep tests for rejection, data integrity, and current behavior.

## Interface

- Fit features into existing workflows. Make each action's scope clear.
- Keep selection controls next to the items they affect. Place warnings outside that group and keep recovery actions available even when a list is empty.
- Reuse shared components so buttons, icons, menus, and dialogs look and behave consistently.
- Assign colors by purpose across themes. Use consistent spacing and typography. Keep controls in place as selections change.
- Use concise English. Describe empty states plainly and put optional help in tooltips.

## Tests and review

- Test observable behavior and important edge cases. Share cases for common rules. Avoid duplicate tests and assertions tied to implementation details.
- Test concurrent writes with separate processes when correctness depends on file locks.
- When bugs recur, revisit the design. Fix the root cause, check other affected workflows, and add a regression test.
- Support review findings with evidence and explain the impact.
- Keep disposable build caches separate from review evidence. Preview the exact deletion set before cleanup and stop if it exceeds the intended scope.
- Revisit these principles during quality reviews and before each release. Update them when decisions change.

## Documentation

- Keep general user guidance in a single README. Describe what users can do in plain English, with screenshots where helpful.
- Leave implementation details, development history, and obvious steps out of the README. Keep contributor guidance in CONTRIBUTING.md.
