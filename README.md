# Trivium

**"For the trivial bits of log analysis."**

Trivium is a lightweight desktop app for investigating CSV, JSON, JSONL, and NDJSON logs. Designed for incident response, it combines search, filtering, flags, annotations, timeline analysis, and IOC management.

![Trivium showing a spike in flagged events alongside the Windows logon records](assets/screenshots/overview.png)

## Installation

**[Download Trivium from GitHub Releases](https://github.com/sumeshi/trivium/releases)**

| Platform | Desktop app |
| --- | --- |
| Windows x64 | Portable `.exe` in a ZIP. Requires the [Edge WebView2 Runtime](https://developer.microsoft.com/microsoft-edge/webview2/consumer/). |
| Linux x64 | Debian package (`.deb`) or AppImage in a ZIP. |
| macOS 15+ | Choose `arm64` for Apple Silicon or `x64` for Intel. |

The macOS builds are ad-hoc signed and haven’t been notarized by Apple. If macOS blocks the first launch, see [Apple’s guidance](https://support.apple.com/en-us/102445).

## Features

<table>
  <tr>
    <td width="50%" align="center">
      <a href="#filter-rules"><strong>Filter rules</strong></a><br>
      <img src="assets/screenshots/filter-rules.png" alt="Rules matching failed logons on remote desktop servers">
    </td>
    <td width="50%" align="center">
      <a href="#groups"><strong>Groups</strong></a><br>
      <img src="assets/screenshots/groups.png" alt="Event counts and first and last activity for each account">
    </td>
  </tr>
  <tr>
    <td align="center">
      <a href="#bulk-annotate"><strong>Bulk annotate</strong></a><br>
      <img src="assets/screenshots/bulk-annotation.png" alt="Applying a flag, a tag, and a note to matching rows">
    </td>
    <td align="center">
      <a href="#extract"><strong>Extract</strong></a><br>
      <img src="assets/screenshots/extracted-values.png" alt="Extracted IP addresses with occurrence and row counts">
    </td>
  </tr>
  <tr>
    <td align="center">
      <a href="#unified-timeline"><strong>Unified timeline</strong></a><br>
      <img src="assets/screenshots/unified-timeline.png" alt="Security, VPN, and proxy events in chronological order">
    </td>
    <td align="center">
      <a href="#search-across-logs"><strong>Search across logs</strong></a><br>
      <img src="assets/screenshots/search-across-logs.png" alt="Matches for one IP address in four open logs">
    </td>
  </tr>
  <tr>
    <td align="center">
      <a href="#first--last-seen"><strong>First / Last Seen</strong></a><br>
      <img src="assets/screenshots/first-last-seen.png" alt="First and last events for the selected source IP">
    </td>
    <td align="center">
      <a href="#compare-rows"><strong>Compare rows</strong></a><br>
      <img src="assets/screenshots/compare-rows.png" alt="Differences between a failed logon and two successful logons">
    </td>
  </tr>
</table>

### Log viewer

Preview files before import. Choose the encoding, CSV delimiter, headers, and columns to keep. Reuse your selection across files with matching column names and order. You can also recover readable rows from malformed files.

Open logs in separate tabs. Pin, hide, resize, or reorder columns and inspect full records, including nested JSON. If Trivium doesn’t recognize a timestamp, **Parse date/time** lets you preview a custom format in UTC.

Flag events as **Safe**, **Suspicious**, or **Critical**. Add notes and tags, or bookmark individual rows to revisit them later.

### Search syntax

Search all columns or just the ones you choose. Text searches are case-insensitive.

| Query | Matches |
| --- | --- |
| `morgan.lee 4625` | Both terms, even in different columns |
| `4624\|4625` | Either term |
| `morgan.lee -4625` | Rows containing `morgan.lee` but excluding `4625` |
| `"Logon failed"` | A phrase within one cell |
| `EventID:4625` | `4625` in the EventID column |
| `"Source IP":203.0.113.42` | An IP address in a column whose name contains a space |
| `@tag:review` | Rows tagged `review` |
| `@tag:*` | Rows with any tag |

### Filter rules

Combine text, number, and date conditions with AND, OR, and NOT. For example, find failed logons where `EventID` equals `4625` and `Computer` contains `RDS-`. Save searches, rules, column layouts, and sort order as presets for similar logs.

### Groups

Group results by one or more columns. For example, count how often each account logged on to each host. Choose a time column to jump to each group’s first or last event. Use **Column stats** to spot rare values in a single column.

### Bulk annotate

Apply flags, notes, and tags to selected rows, the current results, or every row in a log. You can undo the last bulk change.

### IOC rules

Turn a cell value into an indicator of compromise (IOC) rule to flag or tag matching rows. Import and export IOC rules as CSV to reuse them across investigations.

### Extract

Use built-in or custom [regex patterns](assets/screenshots/search-pattern.png) to find IP addresses, URLs, or hashes. [Extract matching values](assets/screenshots/filter-extract.png) from selected columns in the full log or the current results. A new tab lists each distinct value, its total occurrences, and the number of rows containing it.

### Timeline

View event counts over time by flag or tag. Select a spike to inspect the underlying rows, use **Time analysis** to find gaps and bursts, or open **Nearby events** to see what happened before and after a specific event.

### Unified timeline

Combine events from logs with different formats in chronological order. Trivium uses each tab’s filters and visible columns by default. [Choose a time column and event fields](assets/screenshots/merge-setup.png) for each log. Only events with valid timestamps appear, and each links back to its source row.

### Search across logs

Search all open log files for a selected cell value. For example, check which VPN and proxy logs contain the IP address `203.0.113.42`. Each log’s match count includes rows hidden by filters. Open one log’s matches in a new tab or combine just the matching events in a [unified timeline](#unified-timeline).

### First / Last Seen

In row details, choose a time column to jump to the earliest or latest event with the same field value in the current results.

### Compare rows

Compare selected rows side by side against a baseline. Highlight only the differences and ignore fields such as timestamps or record IDs to group otherwise identical rows.

### Save & export

Trivium saves imported logs, filters, and annotations in local projects. Select several projects in **Recent** to open or delete them together. Closing a temporary tab discards its results and annotations.

Export all rows, filtered results, or a selection to CSV. Include annotations to restore flags, notes, tags, and bookmarks on reimport. Exported CSVs can still contain sensitive source data.

## Appearance

### Color themes

Choose from 14 built-in themes or create your own. Import and export custom themes as JSON.

<table>
  <tr>
    <td width="50%"><img src="assets/screenshots/themes-light-dark.png" alt="Light and Dark"></td>
    <td width="50%"><img src="assets/screenshots/themes-trivium-yozora-shion-kasumi.png" alt="Trivium, Yozora, Shion, and Kasumi"></td>
  </tr>
  <tr>
    <td><img src="assets/screenshots/themes-toki-sakura-kohaku-yukari.png" alt="Toki, Sakura, Kohaku, and Yukari"></td>
    <td><img src="assets/screenshots/themes-sora-nagi-hisui-sumire.png" alt="Sora, Nagi, Hisui, and Sumire"></td>
  </tr>
</table>

### Wallpaper

Use a local PNG, JPEG, or WebP image as your wallpaper.

![Log entries over a photograph of my dog](assets/screenshots/themes-wallpaper.png)

*And yes, that's my adorable dog in the screenshot.*

## Automation

Use the standalone CLI to automate searches and CSV exports. See the [CLI reference](CLI.md) and [Python example](examples/automate.py).

## Version compatibility

Major and minor releases may introduce breaking changes. Use the same major and minor versions for the desktop app, CLI, projects, and presets. Patch releases are generally compatible.

Local projects are intended for active investigations. For long-term access, export the relevant rows and annotations to CSV and keep them with your report.

To stop repeated warnings about an incompatible project, choose **Projects → Open projects folder**. Back up and delete only the subfolder named in the warning.

## Contributing

Trivium is under active development. We review bug reports and feature requests on [GitHub Issues](https://github.com/sumeshi/trivium/issues).

We welcome new color themes and small adjustments to existing ones. We may add your theme to the built-in collection.

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, testing, and pull requests. [DESIGN.md](DESIGN.md) covers the design principles contributors and coding agents should follow.

## License

Trivium is released under the [MIT License](LICENSE). See [third-party notices](THIRD_PARTY_LICENSES.txt).

## Acknowledgments

Trivium was inspired by Eric Zimmerman's [Timeline Explorer](https://ericzimmerman.github.io/).  
Many thanks to him for his excellent work.
