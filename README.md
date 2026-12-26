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
  <tr><th width="50%">Search across logs</th><th width="50%">Unified timeline</th></tr>
  <tr>
    <td><img src="assets/screenshots/search-across-logs.png" alt="Matches for one IP address in four open logs"></td>
    <td><img src="assets/screenshots/unified-timeline.png" alt="Security, VPN, and proxy events in chronological order"></td>
  </tr>
  <tr><td>Trace an IP address or username across logs.</td><td>Put events from different logs in time order.</td></tr>
</table>

<table>
  <tr><th width="50%">First / Last Seen</th><th width="50%">Compare rows</th></tr>
  <tr>
    <td><img src="assets/screenshots/first-last-seen.png" alt="First and last events for the selected source IP"></td>
    <td><img src="assets/screenshots/compare-rows.png" alt="Differences between a failed logon and two successful logons"></td>
  </tr>
  <tr><td>Jump to the first or last occurrence of a value.</td><td>Compare failed and successful logons side by side.</td></tr>
</table>

<table>
  <tr><th width="50%">Filter rules</th><th width="50%">Groups</th></tr>
  <tr>
    <td><img src="assets/screenshots/filter-rules.png" alt="Rules matching failed logons on remote desktop servers"></td>
    <td><img src="assets/screenshots/groups.png" alt="Event counts and first and last activity for each account"></td>
  </tr>
  <tr><td>Find failed logons on remote desktop servers.</td><td>Count events by account, host, or both.</td></tr>
</table>

<table>
  <tr><th width="50%">Extract</th><th width="50%">Bulk annotate</th></tr>
  <tr>
    <td><img src="assets/screenshots/extracted-values.png" alt="Extracted IP addresses with occurrence and row counts"></td>
    <td><img src="assets/screenshots/bulk-annotation.png" alt="Applying a flag, a tag, and a note to matching rows"></td>
  </tr>
  <tr><td>Pull IP addresses out of log messages.</td><td>Flag, tag, or add notes to related events.</td></tr>
</table>

### Investigate across logs

An unfamiliar IP address turns up in a failed logon. Where else does it appear? **Search across logs** checks every column in each open log file, including rows hidden by filters. In this example, `203.0.113.42` appears in 525 rows across the security, VPN, and proxy logs. Open one log’s matches or build a **Unified timeline** from just the matching rows.

If you’ve already narrowed down each log, start a timeline from a tab. By default, it uses each tab’s filters and visible columns. You can [choose the time column and event fields](assets/screenshots/merge-setup.png) for each log. Only events with valid timestamps appear, and each links back to its source row.

### Log viewer

Preview logs before import. Choose the encoding, CSV delimiter, headers, and columns to keep. Reuse your selection across files with matching column names and order. If a file is malformed, you can recover readable rows.

Open logs in separate tabs. Pin, hide, resize, or reorder columns and inspect a full row, including nested JSON. If Trivium doesn’t recognize a timestamp, **Parse date/time** lets you preview a custom format in UTC.

### Search & filter

Search all columns or just the ones you choose. Combine text, number, and date rules with AND, OR, and NOT. Save searches, rules, column layouts, and sort order as presets for recurring investigations.

#### Search syntax

Text searches are case-insensitive.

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

### Patterns & extraction

Use built-in or custom [regex patterns](assets/screenshots/search-pattern.png) to find rows containing URLs, hashes, or IP addresses. To get a list of the values themselves, [extract matches](assets/screenshots/filter-extract.png) from the whole log or the current results. The new tab shows how often each value occurs and how many rows contain it.

### Timeline & analysis

Select a spike in the timeline to inspect the events behind it. Break down activity by flag or tag, look for gaps and bursts, or open **Nearby events** to see what happened before and after a particular row.

Use **Column stats** to spot rare values and **Groups** to count combinations such as account and host. In row details, **First / Last Seen** finds the earliest and latest events with the same field value in the current results.

**Compare rows** highlights differences against a baseline. Ignore timestamps or record IDs to group otherwise identical rows.

### Flags, annotations & IOC rules

Flag events as **Safe**, **Suspicious**, or **Critical**. Add notes and tags, or bookmark a row to revisit it in context. Turn a cell value into an indicator of compromise (IOC) rule to flag or tag matching rows. Import and export rules as CSV to reuse them across investigations.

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

Use a local PNG, JPEG, or WebP image as the table wallpaper.

![Log entries over a photograph of my dog](assets/screenshots/themes-wallpaper.png)

*And yes, that's my adorable dog in the screenshot.*

## Automation

Use the standalone CLI to automate searches and CSV exports. See the [CLI reference](CLI.md) and [Python example](examples/automate.py).

## Version compatibility

Trivium is under active development. Breaking changes may occur between major or minor releases. Projects, presets, and CLI clients require matching major and minor versions. Patch releases are generally compatible.

To stop repeated warnings about an incompatible project, choose **Projects → Open projects folder**. Back up and delete only the subfolder named in the warning.

## License

Trivium is released under the [MIT License](LICENSE). See [third-party notices](THIRD_PARTY_LICENSES.txt).

## Acknowledgments

Trivium was inspired by Eric Zimmerman's [Timeline Explorer](https://ericzimmerman.github.io/).  
Many thanks to him for his excellent work.

[GitHub Issues](https://github.com/sumeshi/trivium/issues)
