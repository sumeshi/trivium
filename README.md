# Trivium

**"For the trivial bits of log analysis."**

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg?style=flat)](LICENSE)

![trivium-logo](assets/branding/banner.png)

## Introduction

**Trivium** is a desktop application for exploring and investigating logs in CSV and JSON formats.

Designed for incident response, it brings together searching, filtering, flags, annotations, timeline analysis, IOC management, and other tools for working with log data.

Let's spend as little time as possible on the trivial stuff.

<img src="assets/screenshots/overview.png" alt="Trivium log viewer" width="720">

## Getting Started

1. [Download Trivium](#installation) for your platform.
2. Open or drop a CSV, JSON, JSONL, or NDJSON file into the window, then review the import settings.
3. Use the search box to narrow down rows, or open **Filter → Rules** to build more complex conditions.
4. Mark rows as **Safe**, **Suspicious**, or **Critical**, and add notes or tags as you investigate.
5. Export the rows you need to CSV. Your investigation is saved automatically, so you can reopen it later from **Projects**.

## Features

### Log Viewer

View CSV, JSON, JSONL, and NDJSON logs in a table, including nested JSON records. Click a cell to inspect the full record without scrolling through all its columns.

CSV and JSON imports support up to 4,096 data columns. CSV can also include leading Trivium annotation blocks. For JSON, flattened column paths can total up to 8 MiB. Imports exceeding these limits report an error.

Imports are strict by default. **Import options** lets you open CSV without a header row, select an encoding, or choose **Recover readable records**. Unicode BOMs are recognized automatically; BOM-less Windows-1252 and Shift JIS require a selection. Recovery retains extra CSV fields, fills missing trailing fields with null, and skips invalid CSV/JSONL records where boundaries are known. A broken JSON array stops at its unreadable remainder. The saved import report shows repair/skip counts and up to 30 issue locations and reasons; the original file and its SHA-256 remain unchanged.

**Preview** is collapsed by default. Open it to inspect a bounded sample before importing; suggested CSV delimiters are applied only when you choose them. Records are limited to 64MiB while reading, with cancellation checks; JSONL checks both encoded and decoded size. JSONL recovery can also skip invalid UTF-16, UTF-32, or Shift JIS lines without inserting replacement characters.

The import report records the delimiter, recovery mode, and annotation restoration setting. **Preview skipped** shows readable excerpts from records skipped during recovery. **Export JSONL** writes the summary and the full list of issues.

Open multiple files in tabs, reorder and resize columns, hide columns you don't need, and pin important columns in place.

You can also drag and drop files into the window to review the import settings before opening them.

When importing multiple files, select a file in the list to preview it or set its CSV delimiter.

### Search & Filter

Search for keywords, restrict searches to selected columns, or build more complex conditions using AND, OR, and NOT. Use the back and forward buttons to revisit previous filter rules.

Right-click a cell and choose **Search** to add a **contains** rule. It looks for the full cell text literally in the **Search in** columns and keeps your current query and filters.

Save filter rules, column layouts, and sort order as presets for files with matching columns.

<img src="assets/screenshots/filter-rules.png" alt="Filter rules matching EventID 4624" width="720">

#### Search Syntax

Use the search box to narrow down results with case-insensitive text matching. It does not support parentheses or regular expressions directly. Choose **Patterns ▾** for regular expression patterns, or use **Filter → Rules** for grouped AND/OR conditions and numeric or datetime comparisons.

| Example | Description |
| --- | --- |
| `powershell` | Find rows containing the specified text |
| `error timeout` | Find rows containing both terms, possibly in different searched columns (AND) |
| `error\|warn` | Find rows containing either term (OR) |
| `-test` | Exclude rows containing `test` (NOT) |
| `EventID:4624` | Find rows containing `4624` in the `EventID` column |
| `"Event ID":4624` | Find rows containing `4624` in a column named `Event ID` |
| `"powershell -enc"` | Find the quoted phrase within a single cell |
| `-"powershell -enc"` | Exclude rows with the quoted phrase within a single cell |
| `@tag:review` | Find rows tagged with `review` |
| `@tag:*` | Find rows with any tag |

#### Search Patterns

Use **Patterns ▾** beside the search box to select built-in or saved regular expressions, or create your own. Text queries, selected patterns, and filter rules are combined with AND. The column selector applies to both text queries and patterns. Applied pattern definitions are saved with the investigation, so later edits do not silently change existing filters.

Built-in patterns cover IP addresses, CIDRs, URLs, email addresses, hashes, paths, Windows identifiers, defanged IOCs, and encoded or structured values. Hash patterns identify hexadecimal candidates of a given length; they do not determine the hashing algorithm. Structural checks do not verify signatures, ownership, or network reachability.

**IPv4-like** and **IPv6-like** patterns match complete address, CIDR, or endpoint tokens. For complete URLs, use the URL pattern; IP-like patterns do not extract an address from the middle of a URL that contains a path. Supported network patterns recognize defanged spellings and preserve the original text in extracted results. The Base64 pattern identifies candidates, so unrelated identifiers and hashes may also match its syntax.

Custom pattern JSON files can be imported through the pattern picker.

<img src="assets/screenshots/search-pattern.png" alt="Search pattern picker with built-in patterns" width="720">

### Extract

Open **Filter → Extract**, choose whether to scan all rows or the current results, select the source columns, and then pick a pattern. Trivium opens the extracted values in a temporary CSV tab with **Value**, **Count** (occurrences), and **Rows** (source rows containing the value). Three occurrences in a single row count as **Count: 3 / Rows: 1**. Hidden source columns can also be included. If a result column shares a name with a source field, Trivium adds a number to the result name, such as **Count (2)**.

Pattern filters and extraction read decoded JSON primitive values and exclude object keys. Extraction counts each primitive once across overlapping parent and child selections.

<img src="assets/screenshots/filter-extract.png" alt="Extract panel with source rows, columns, and patterns" width="720">

Search, sort, and export extracted values using the same controls as any other CSV. Temporary result tabs do not appear in **Recent** and are deleted when closed, so export the results if you want to keep them. If exact aggregation reaches its memory limit, narrow the source rows or columns and try again.

<img src="assets/screenshots/filter-extract2.png" alt="Extracted URLs in a temporary CSV tab" width="720">

### Flags & Annotations

Assign one of three flags to rows as you investigate:

- **Safe** — Rows you have determined to be harmless
- **Suspicious** — Rows that may need further investigation
- **Critical** — Rows you have identified as significant or problematic

You can also add notes, tags, and bookmarks to individual rows. Open **Bookmarks** in the table toolbar to list bookmarks in the current results. Choose a row to jump to it with its surrounding results, or turn on **Show bookmarked rows only** to filter the table.

Use **Mark → Bulk annotate** to apply flags, notes, or tags to selected rows, the current results, or all rows. You can undo the most recent bulk operation.

Open **Mark → Tags** to see the tags used in the project, ordered by row count. Click a tag to search for it, or use its filter icon to add an exact tag condition to the current Rules.

Right-click a cell or use its record details to create an IOC rule from the exact value. In **Mark → IOC rules**, switch a rule on and choose **Save & apply** to annotate matching rows across the project. The switch controls the next save. New rules start on, and imported rules start off. To reuse a saved rule, select it and choose **Run on save**. **Undo** restores the affected annotations.

<img src="assets/screenshots/bulk-annotation.png" alt="Bulk annotation of flags and notes" width="720">

### Timeline & Analysis

For logs with a datetime column, the timeline shows when events occurred, including event counts broken down by Safe, Suspicious, Critical, and unflagged rows.

Switch from **Flags** to **Tags** to see the six most frequent tags in the visible time window. An event can count toward several tags, and the interval total counts it once.

Datetime analysis accepts year-first dates with `-`, `/`, or `.`, unpadded components, comma or dot fractions, UTC/GMT and numeric offsets, and English month names with an explicit zone. Missing zones mean UTC. Nanoseconds and source text are preserved; ambiguous month/day ordering and numeric epochs are not guessed.

Zoom in on periods of high activity, or select a time range to narrow down the table. Value counts, rare values, time gaps, and grouping tools provide other ways to explore the data.

In **Analyze → Groups**, add grouping columns and choose a time column to see the first and last events in the current filtered results. Click either time to jump to its source row. Use the calendar button to group parseable timestamps in a mixed column by UTC day, then choose a different granularity if needed. Open the grouping in a temporary CSV tab to see each combination of keys, its count, and its first and last timestamps together. Export the tab to keep the results.

Right-click a row to open **Nearby events**. Choose the timestamp column and a window of 5 minutes, 30 minutes, or 1 hour on either side of the selected event. Trivium searches the whole file and opens the results in a temporary tab with their source row numbers. Nearby results preserve the distinction between absent cells and empty text, including short rows from recovered CSV imports and missing fields from JSON sources. JSON results also preserve explicit null values. Export the tab to keep the results.

Trivium detects common timestamp formats such as `2026-12-04T10:03:28Z` automatically. For other formats, right-click a column header and choose **Parse date/time…**. Enter a format such as `dd/MM/yyyy HH:mm:ss` and check the sample values before applying it. Choose **Auto** to restore automatic detection.

Right-click a datetime column header to set a UTC offset for that column. The header shows the selected offset. The setting is saved with the project and affects timestamp display. Filters, sorting, and exports still use the source values or their normalized instants.

<img src="assets/screenshots/timeline-analysis.png" alt="Timeline analysis of log events" width="720">

### Save & Export

Trivium automatically saves each investigation as a local project, including its filters and annotations. Closing a tab does not delete the project; reopen it from **Projects** to continue your investigation.

Export **all rows, the current results, or selected rows** to CSV, optionally including flags, notes, tags, and bookmarks.

When sharing a CSV without annotations, turn off **Include annotations** and select **Exclude original annotation columns** if available. Earlier notes and tags can remain in the source columns, even in grouped results and nearby events. If **Exclude possible annotation columns** appears, review the listed names before excluding them. Ordinary data columns can have the same names.

For JSON data, hiding a nested field can leave its value in a parent column. When the export dialog lists parent columns, hide those columns too before sharing the file.

To restore annotations from an exported CSV, keep all six annotation columns first in their original order. If any are missing, reordered or ambiguous, turn off **Restore Trivium annotations** to import the file as ordinary data.

CSV exports preserve source values. Spreadsheet software can interpret cells starting with `=`, `+`, `-`, or `@` as formulas; review untrusted exports in a text viewer.

The Save dialog asks for confirmation before replacing an existing file.

Use **Cancel** during a running search, import, or CSV export. A canceled search keeps its filters available for retry. A canceled import keeps files that finished and leaves the remaining files selected.

## Appearance

### Themes

Choose from a variety of color themes to suit your preferences.

Use **⋮ → Appearance → Edit colors** to enter hexadecimal colors, preview changes, and save a custom theme. You can also import and export themes as JSON.

<img src="assets/screenshots/themes-light-dark.png" alt="Light and Dark themes" width="720">

<img src="assets/screenshots/themes-toki-sakura-kohaku-yukari.png" alt="Toki, Sakura, Kohaku, and Yukari themes" width="720">

<img src="assets/screenshots/themes-sora-nagi-hisui-sumire.png" alt="Sora, Nagi, Hisui, and Sumire themes" width="720">

<img src="assets/screenshots/themes-yozora-shion-kasumi.png" alt="Yozora, Shion, and Kasumi themes" width="720">

### Wallpaper

Choose a local PNG, JPEG, or WebP image as the table wallpaper. It covers the table body, including fixed columns, and scales to fill the available area.

<img src="assets/screenshots/themes-wallpaper.png" alt="Appearance settings with a custom table wallpaper" width="720">

*And yes, that's my adorable dog in the screenshot.*

## Automation

The standalone `trivium-cli` executable provides an interface for scripts and LLM-assisted investigations. Give an AI client the single-file [CLI reference](CLI.md), or use the [Python example](examples/automate.py) to get started.

The example uses only the Python standard library. Run it from the repository root to import a log into a workspace and print matching rows:

```sh
python examples/automate.py --cli /path/to/trivium-cli --workspace ./investigation --source /path/to/events.csv --search powershell
```

Automation exports require `allowOverwrite: true` to replace an existing file.

## Installation

Download the desktop app for your platform from [GitHub Releases](https://github.com/sumeshi/trivium/releases). The optional CLI is a separate ZIP for each platform.

- **Windows x64** — Portable `.exe` in a ZIP archive. Requires the [Microsoft Edge WebView2 Runtime](https://developer.microsoft.com/en-us/microsoft-edge/webview2/).
- **Linux x64** — Debian package or AppImage in a ZIP archive.
- **macOS 15 or later (experimental)** — Unzip `Trivium.app` and move it to Applications. Choose `arm64` for Apple Silicon or `x64` for Intel.

The macOS builds are ad-hoc signed and have not been notarized by Apple. macOS may block the first launch. See [Apple’s guidance on opening downloaded apps](https://support.apple.com/en-us/102445).

### Upgrading to 0.6

Use matching desktop and CLI builds. New imports store the case ID in both the database and the data file. Trivium 0.5.0 and earlier cannot open these new cases. Existing 0.5.0 cases remain readable without conversion.

Back up and restore each case directory as a unit. Trivium checks the row count and column IDs when opening older cases, but those checks cannot distinguish files with the same layout and row count.

If Trivium reports that a saved Groups filter is obsolete, rebuild the affected rule in **Filter → Rules**. If a saved pattern uses an obsolete built-in definition, select the current built-in separately and review the matches before saving it.

## Feedback

Bug reports and feature requests are welcome in [GitHub Issues](https://github.com/sumeshi/trivium/issues).

## License

Trivium is released under the [MIT License](LICENSE).

### Third-party Licenses

Trivium includes third-party open-source software distributed under their respective licenses.

Copyright notices and license terms for third-party components are provided in `THIRD_PARTY_LICENSES.txt`, included with each binary distribution.

## Acknowledgments

Trivium was inspired by Eric Zimmerman's [Timeline Explorer](https://ericzimmerman.github.io/). Many thanks to him for his excellent work.
