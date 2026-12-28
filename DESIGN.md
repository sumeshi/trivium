# Design principles

These principles guide implementation and review. Revisit them before each release. When a shared decision changes, update the guidance and explain why.

## Ownership and shared behavior

- Give each piece of state one owner. Derive totals and summaries from the underlying data.
- Put validation and limits in the operation shared by all callers. A new entry point should inherit the same checks.
- Share code when the same rule must change everywhere. Keep independent rules separate. Remove unused code and dependencies.
- Write code and comments in English. Name operations after their effects. Use comments to explain constraints and decisions the code cannot express.

## Data integrity

- Preserve precision and distinguish missing values, nulls, empty strings, and literal text. Report any skipped or incomplete data.
- Preserve the user’s input in saved work and undo history. Normalize a copy for execution or comparison.
- Tie results and confirmations to the inputs the user reviewed. Discard late results after inputs change. Recheck the target before replacing or deleting data.
- Keep the original recoverable until a change succeeds. Verify the target and scope before writing or deleting data. Preserve active locks during these checks.
- Distinguish a rejected request from a failed write. Explain a rejection immediately. Keep unsaved work visible and available for retry.

## Performance

- Measure time and peak memory on the same representative workload before and after an optimization.
- Limit preview reads and memory use. Show the readable portion and explain where parsing stopped. Leave recovery to an explicit import option.
- Compute results incrementally where possible. Avoid scanning an entire dataset for a sample.
- Budget caches by bytes when item sizes vary. If a cache cannot be written, reading the original data should still work.

## Compatibility

- Validate self-contained settings by their contents. For release-dependent formats and interfaces, use the application version and a single shared compatibility check.
- Reject incompatible data before use, explain why, and preserve the original. Isolate invalid settings so unrelated data remains available.
- When support ends, remove obsolete readers, migrations, and fixtures. Keep tests that verify rejection without data loss.

## Interface

- Reuse components and interaction patterns for equivalent actions. Buttons, menus, and dialogs should share icons, keyboard behavior, and focus handling.
- Follow the displayed order for keyboard navigation, including items that load on demand. Preserve focus on the same item across redraws unless the user has moved on.
- Give each color a consistent purpose across themes. Use shared spacing and typography. Avoid moving existing controls when the selection changes.
- Place selection controls next to the items they affect. Show whether an action applies to selected items, filtered results, or the full collection.
- Distinguish temporary results from saved work. Make the consequences of closing, deleting, or replacing data clear before the action.
- Use concise English. Describe the current state in empty views and keep recovery actions accessible.

## Verification

- Test observable outcomes, including empty inputs, boundary values, and failures. Share test cases for common rules.
- Test concurrent changes when operations share data. Use separate processes when correctness depends on file locks.
- When a bug recurs, identify the shared rule and check every caller. Add a regression test where the rule is enforced.
- Support review findings with a reproducible example or a code path and explain the impact.

## Documentation

Keep general user guidance in one README. Describe what users can do and when it helps. Use screenshots where they clarify a workflow. Keep development setup, technical details, and checks in CONTRIBUTING.md.
