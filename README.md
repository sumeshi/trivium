# Trivium

**"For the trivial bits of log analysis."**

Trivium is a lightweight desktop log viewer for incident response. It combines search, filtering, flags, annotations, timeline analysis, and IOC rules.

![A spike in flagged events alongside Windows logon records](assets/screenshots/overview.png)

## Installation

**[Download from GitHub Releases](https://github.com/sumeshi/trivium/releases)**

| Platform | Desktop app |
| --- | --- |
| Windows x64 | Portable `.exe` in a ZIP. Requires the [Edge WebView2 Runtime](https://developer.microsoft.com/microsoft-edge/webview2/consumer/). |
| Linux x64 | Debian package (`.deb`) or AppImage in a ZIP. |
| macOS 15+ | Choose `arm64` for Apple Silicon or `x64` for Intel. |

The macOS builds are ad-hoc signed and haven’t been notarized by Apple. If macOS blocks the first launch, see [Apple’s guidance](https://support.apple.com/en-us/102445).

## Features

Import CSV, JSON, JSONL, or NDJSON logs and triage events by marking them **Safe**, **Suspicious**, or **Critical**. Add notes and tags, and bookmark rows to revisit later.

Preview files before import and choose the encoding, CSV delimiter, and columns to keep. Each log opens in its own tab, where you can reorder, hide, or freeze columns. Resize columns individually or fit them all to the rows on screen. Reopen a project from **Recent** to restore your layout, search, filters, and sort order.

Search, filter, and group events to review related rows together. Flag them as you go, then look for patterns on the timeline. Export the results to CSV for a report or further analysis in another tool.

The **?** button in the search bar shows query syntax and examples.

Preview and display decoded text from Base64 or percent-encoded values, including fragments in log messages. Search, filters, copying, and CSV export use the original values.

The tools below help you compare individual events and trace activity across logs.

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

### Filter rules

Combine conditions on text, numbers, dates, and times with AND, OR, and NOT. For example, find failed logons where `EventID` equals `4625` and `Computer` contains `RDS-`. Save searches, rules, column layouts, and sort order as presets for similar logs.

### Groups

Group results by one or more columns. For example, count how often each account logged on to each host. Choose a time column to jump to each group’s first or last event. Use **Column stats** to spot rare values in a single column.

### Bulk annotate

Annotate selected rows, the current results, or every row in a log at once. You can undo the last bulk change.

- **Flags** record your assessment of each event.
- **Notes** capture details such as why a particular logon was expected.
- **Tags** let you find related events in a single search. For example, use a CVE ID to tag events linked to the same vulnerability.

### IOC rules

Indicator of compromise (IOC) rules flag matching rows across the entire log and can also add tags. Use a search query to find a domain name anywhere in a message, or match an exact value in a specific column. Import and export rules as CSV to reuse them across investigations.

### Extract

Use built-in or custom regular expressions to extract IP addresses, URLs, or hashes from selected columns in the full log or the current results. A new tab lists each distinct value, how often it occurs, and how many rows contain it.

### Timeline

View event counts over time by flag or tag. Click a bar to inspect a spike or **drag across the chart** to filter rows by time range. Use **Time analysis** to find gaps and bursts, or open **Nearby events** to see what happened before and after a specific event.

Common log timestamps, including Apache, Tomcat and Linux audit formats, are recognized automatically. Import also detects Unix time units and unambiguous day/month order in timestamp columns. Use **Parse date/time** in the column menu to preview a format, change the unit or set a 12-month window for syslog entries without a year.

### Unified timeline

Combine VPN, web application, and operating system logs in chronological order, even when their formats and columns differ. Use the shared **Timestamp** and **Source** columns to see what happened in the seconds before and after a sign-in. Each event links back to its source row.

### Search across logs

Search across open log tabs for a selected cell value. For example, check which VPN and proxy logs contain the IP address `203.0.113.42`. Each log’s match count includes rows hidden by filters. Open one log’s matches in a new tab or combine just the matching events in a [unified timeline](#unified-timeline).

### First / Last Seen

Jump from row details to the earliest or latest event with the same field value in the current results. This can help pinpoint when an unusual user agent first appeared in a series of requests.

### Compare rows

Compare selected events side by side. Differences are highlighted within each field so you can spot small changes, such as a single character in a username or a changed parameter in a long URL.

### Save & export

Imported logs, filters, and annotations are saved in local projects. Open or delete multiple projects at once in **Recent**.

Export all rows, filtered results, or a selection to CSV. Include annotations to restore them on reimport.

**Unified timeline** and **Extract** open temporary tabs. Closing one discards its results and annotations. Export them to CSV first if you need them for further analysis.

Projects are stored in your operating system’s application data folder, separate from the source files. Projects and CSV exports can contain sensitive data. When the investigation ends, delete any projects you no longer need. This leaves the source files intact.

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

*That’s my dog!*

## Automation

The standalone CLI lets AI agents and scripts automate log searches and CSV exports. See the [CLI reference](CLI.md) and [Python example](examples/automate.py).

## Notes

- Major and minor releases may introduce breaking changes. Use matching major and minor versions for the desktop app, CLI, projects, and presets. Patch releases are generally compatible.
- Local projects are intended for short-term analysis. For long-term storage, export the relevant rows and annotations to CSV and keep them with your report. To reopen a saved project later, keep a compatible version of the app with it.
- If older projects fail to load after an upgrade, choose **Projects → Open projects folder**. Back up the affected folders first. Removing just those folders can resolve errors caused by incompatible data.

## Contributing

Development is ongoing. We review bug reports and feature requests on [GitHub Issues](https://github.com/sumeshi/trivium/issues).

New color themes and small palette changes make good first contributions and may appear in future releases.

See [CONTRIBUTING.md](CONTRIBUTING.md) for technical details. [DESIGN.md](DESIGN.md) offers design guidance for contributors and coding agents.

## License

Licensed under the [MIT License](LICENSE). See [third-party notices](THIRD_PARTY_LICENSES.txt).

## Acknowledgments

Special thanks to Eric Zimmerman for developing [Timeline Explorer](https://ericzimmerman.github.io/), the inspiration for this project.
