# Design principles

## Code and performance

- Give each piece of state one owner. Derive values where possible and define shared rules, validation, and limits once.
- Use abstractions only when they clarify responsibilities. Keep distinct behaviors separate. Remove obsolete code, dependencies, and compatibility workarounds.
- Write code and comments in English. Use clear names and reserve comments for non-obvious decisions.
- Avoid repeated work. Measure performance under realistic workloads before optimizing or imposing limits.

## Data integrity

- Preserve values and precision. Distinguish missing values from empty strings and literal text. Never silently drop data or present stale results as current.
- Distinguish temporary data from saved work. Show what users are about to delete or replace before they confirm.

## Interface

- Fit features into existing workflows. Make each action's scope clear.
- Reuse shared components so buttons, icons, menus, and dialogs look and behave consistently.
- Assign colors by purpose across themes. Use consistent spacing and typography. Keep controls in place as selections change.
- Use concise English. Describe empty states plainly and put optional help in tooltips.

## Tests and review

- Test observable behavior and important edge cases. Share cases for common rules. Avoid duplicate tests and assertions tied to implementation details.
- When bugs recur, revisit the design. Fix the root cause, check other affected workflows, and add a regression test.
- Support review findings with evidence and explain the impact.

## Documentation

- Keep general user guidance in a single README. Describe what users can do in plain English, with screenshots where helpful.
- Leave implementation details, development history, and obvious steps out of the README. Keep contributor guidance in CONTRIBUTING.md.
