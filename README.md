# Trivium

**"For the trivial bits of log analysis."**

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg?style=flat)](LICENSE)

![trivium-logo](assets/branding/banner.png)

Trivium is a lightweight desktop app for investigating CSV, JSON, JSONL, and NDJSON logs.

Designed for incident response, it brings together searching, filtering, flags, annotations, timeline analysis, IOC management, and other tools for working with log data.

<img src="assets/screenshots/overview.png" alt="Trivium log viewer" width="720">

## Installation

**[Download Trivium from GitHub Releases](https://github.com/sumeshi/trivium/releases)**

| Platform | Desktop app |
| --- | --- |
| Windows x64 | Portable `.exe` in a ZIP. Requires the [Edge WebView2 Runtime](https://developer.microsoft.com/microsoft-edge/webview2/consumer/). |
| Linux x64 | Debian package (`.deb`) or AppImage in a ZIP. |
| macOS 15+ (experimental) | Choose `arm64` for Apple Silicon or `x64` for Intel. Unzip `Trivium.app` and move it to Applications. |

The Mac builds are ad-hoc signed and haven’t been notarized by Apple. If macOS blocks the first launch, see [Apple’s guidance](https://support.apple.com/en-us/102445).

## Features

### Log viewer

Open multiple logs in separate tabs. Pin, hide, resize, or reorder columns to keep important fields in view. Inspect a full record, including nested JSON, without scrolling across a wide table.

Preview files before importing them. Choose the encoding, CSV delimiter, and header settings. If a file contains malformed records, Trivium can recover readable rows and show which records it skipped.

### Search & filter

Search across the whole table or limit a query to specific columns. Combine filter rules with AND, OR, and NOT to narrow results by text, number, or date. Save rules, column layouts, and sort order as presets for similar logs.

<img src="assets/screenshots/filter-rules.png" alt="Filter rules matching EventID 4624" width="720">

#### Search syntax

Text searches are case-insensitive. Use quotes for phrases and column names with spaces.

| Query | Matches |
| --- | --- |
| `error timeout` | Both terms, even in different columns |
| `error\|warn` | Either term |
| `error -test` | Rows containing `error` but not `test` |
| `"access denied"` | A phrase within one cell |
| `EventID:4624` | Rows where `EventID` contains `4624` |
| `"Event ID":4624` | The same search for a column named `Event ID` |
| `@tag:review` | Rows tagged `review` |
| `@tag:*` | Rows with any tag |

### Patterns & extraction

Use built-in or custom regular expressions to find IP addresses, URLs, hashes, and other values in log messages. Combine patterns with keywords and filter rules to narrow the search.

<img src="assets/screenshots/search-pattern.png" alt="Search pattern picker with built-in patterns" width="720">

Extract matching values from specific columns across the whole log or just the current results.

<img src="assets/screenshots/filter-extract.png" alt="Extract panel with source rows, columns, and patterns" width="720">

The results open in a separate tab. Each value has two counts, one for total occurrences and one for the number of rows containing it.

<img src="assets/screenshots/filter-extract2.png" alt="Extracted URLs in a temporary CSV tab" width="720">

### Flags, annotations & IOC rules

Flag events as **Safe**, **Suspicious**, or **Critical**. Add notes and tags, or bookmark a row to revisit it in context. Apply flags, notes, or tags to multiple rows at once.

<img src="assets/screenshots/bulk-annotation.png" alt="Bulk annotation of flags and notes" width="720">

Turn a cell value into an indicator of compromise (IOC) rule to annotate matching rows across the project. Import and export rules as CSV to reuse them in other investigations.

### Timeline & analysis

Explore event counts over time by flag or tag. Select a time range to narrow the table, look for gaps in activity, or open nearby events in a new tab to see what happened before and after a specific event.

<img src="assets/screenshots/timeline-analysis.png" alt="Timeline analysis of log events" width="720">

Compare value counts and spot rare values in a column. Group rows by one or more fields to see how often each combination occurs and jump to its first or last event.

### Save & export

Trivium automatically saves each investigation as a local project, including its filters and annotations. Reopen a project to continue where you left off.

Export all rows, filtered results, or a selection to CSV, with or without annotations. CSV export preserves source values and does not redact sensitive data.

## Appearance

### Color themes

Choose a built-in theme or create your own. You can also import and export custom themes as JSON.

| Light and Dark | Toki, Sakura, Kohaku, and Yukari |
| --- | --- |
| <img src="assets/screenshots/themes-light-dark.png" alt="Light and Dark themes" width="360"> | <img src="assets/screenshots/themes-toki-sakura-kohaku-yukari.png" alt="Toki, Sakura, Kohaku, and Yukari themes" width="360"> |
| **Sora, Nagi, Hisui, and Sumire** | **Yozora, Shion, and Kasumi** |
| <img src="assets/screenshots/themes-sora-nagi-hisui-sumire.png" alt="Sora, Nagi, Hisui, and Sumire themes" width="360"> | <img src="assets/screenshots/themes-yozora-shion-kasumi.png" alt="Yozora, Shion, and Kasumi themes" width="360"> |

### Wallpaper

Use a local PNG, JPEG, or WebP image as the table wallpaper.

<img src="assets/screenshots/themes-wallpaper.png" alt="Appearance settings with a custom table wallpaper" width="720">

*And yes, that's my adorable dog in the screenshot.*

## Automation

Use the standalone CLI to automate searches and CSV exports. See the [CLI reference](CLI.md) and [Python example](examples/automate.py).

## Version compatibility

Trivium is under active development. Breaking changes may occur between major or minor releases. Use desktop and CLI builds with matching major and minor versions. Patch releases are generally compatible.

## License

[MIT License](LICENSE) · [Third-party notices](THIRD_PARTY_LICENSES.txt)

## Acknowledgments

Trivium was inspired by Eric Zimmerman's [Timeline Explorer](https://ericzimmerman.github.io/). Many thanks to him for his excellent work.

[GitHub Issues](https://github.com/sumeshi/trivium/issues)
