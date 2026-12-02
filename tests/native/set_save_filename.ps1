# The Common Item Dialog may expose the Save filename only through UI Automation.
param(
    [long]$DialogHandle,
    [int]$ApplicationId,
    [string]$FixturePath
)

$ErrorActionPreference = "Stop"
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes, System.Windows.Forms
Add-Type @'
using System;
using System.Runtime.InteropServices;
public static class PickerWindow {
    [DllImport("user32.dll")] public static extern IntPtr GetForegroundWindow();
    [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr window);
    [DllImport("user32.dll")] public static extern bool IsWindowEnabled(IntPtr window);
    [DllImport("user32.dll")] public static extern IntPtr GetLastActivePopup(IntPtr window);
    [DllImport("user32.dll")] public static extern uint GetClipboardSequenceNumber();
}
'@
$dialog = [IntPtr]$DialogHandle
$root = [System.Windows.Automation.AutomationElement]::FromHandle([IntPtr]$DialogHandle)
if ($root.Current.ProcessId -ne $ApplicationId) { exit 2 }

function Test-FilenameFocus {
    if ([PickerWindow]::GetForegroundWindow() -ne $dialog -or ![PickerWindow]::IsWindowEnabled($dialog)) { return $false }
    $node = [System.Windows.Automation.AutomationElement]::FocusedElement
    $inFilename = $false
    while ($null -ne $node -and $node.Current.ProcessId -eq $ApplicationId) {
        if ([System.Windows.Automation.Automation]::Compare($node, $root)) { return $inFilename }
        if ($node.Current.AutomationId -eq 'FileNameControlHost' -or
                ($node.Current.Name -replace '[&:]', '').Trim() -eq 'File name') {
            $inFilename = $true
        }
        $node = [System.Windows.Automation.TreeWalker]::RawViewWalker.GetParent($node)
    }
    return $false
}

$byHost = [System.Windows.Automation.PropertyCondition]::new(
    [System.Windows.Automation.AutomationElement]::AutomationIdProperty, "FileNameControlHost")
$byEdit = [System.Windows.Automation.PropertyCondition]::new(
    [System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Edit)
$descendants = [System.Windows.Automation.TreeScope]::Descendants
$deadline = [DateTime]::UtcNow.AddSeconds(10)
$sentMnemonic = $false
do {
    $container = $root.FindFirst($descendants, $byHost)
    if ($null -ne $container) {
        # On some Shell versions only the containing combo has a writable ValuePattern.
        $fields = @($container) + @(foreach ($child in $container.FindAll($descendants, $byEdit)) { $child })
    } else {
        # English GitHub runner. Exclude the separate search and location fields.
        $fields = @($root.FindAll($descendants, $byEdit) | Where-Object {
            ($_.Current.Name -replace '[&:]', '').Trim() -eq 'File name'
        })
    }
    $state = @{ filenameFields = $fields.Count; disabledFields = 0; readOnlyFields = 0; missingValue = 0
        dialogEnabled = [int]([PickerWindow]::IsWindowEnabled($dialog))
        foreground = [int]([PickerWindow]::GetForegroundWindow() -eq $dialog)
        secondaryModal = [int]([PickerWindow]::GetLastActivePopup($dialog) -ne $dialog)
        filenameFocus = 0 }
    if ($null -eq $container -and $fields.Count -gt 1) { break }
    foreach ($field in $fields) {
        if (!$field.Current.IsEnabled) { $state.disabledFields++; continue }
        $value = $null
        if (!$field.TryGetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern, [ref]$value)) { $state.missingValue++; continue }
        if ($value.Current.IsReadOnly) { $state.readOnlyFields++; continue }
        $value.SetValue($FixturePath)
        if ($value.Current.Value -ceq $FixturePath) { exit 0 }
        exit 3
    }
    if ($state.dialogEnabled -and !$state.secondaryModal) {
        if (!$state.foreground) {
            [void][PickerWindow]::SetForegroundWindow($dialog)
        } elseif (!$sentMnemonic) {
            [System.Windows.Forms.SendKeys]::SendWait('%n')
            $sentMnemonic = $true
        } elseif (Test-FilenameFocus) {
            $state.filenameFocus = 1
            [System.Windows.Forms.SendKeys]::SendWait('^a')
            if (Test-FilenameFocus) {
                # Clipboard paste preserves Unicode and literal SendKeys metacharacters.
                [System.Windows.Forms.Clipboard]::SetText($FixturePath)
                try {
                    if (!(Test-FilenameFocus)) { break }
                    $sequence = [PickerWindow]::GetClipboardSequenceNumber()
                    [System.Windows.Forms.SendKeys]::SendWait('^v^a^c')
                    while ([PickerWindow]::GetClipboardSequenceNumber() -eq $sequence -and [DateTime]::UtcNow -lt $deadline) {
                        Start-Sleep -Milliseconds 50
                    }
                    if ([PickerWindow]::GetClipboardSequenceNumber() -ne $sequence -and
                            [System.Windows.Forms.Clipboard]::GetText() -ceq $FixturePath) { exit 0 }
                } finally {
                    if ([System.Windows.Forms.Clipboard]::GetText() -ceq $FixturePath) {
                        [System.Windows.Forms.Clipboard]::Clear()
                    }
                }
                break
            }
        }
    }
    Start-Sleep -Milliseconds 100
} while ([DateTime]::UtcNow -lt $deadline)

# Only a bounded match count is published, never filenames, titles or values.
Write-Output ($state | ConvertTo-Json -Compress)
exit 4
