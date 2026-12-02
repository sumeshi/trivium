# Operate the Common Item Dialog's accessible filename or replacement prompt.
param(
    [long]$DialogHandle,
    [int]$ApplicationId,
    [string]$FixturePath,
    [ValidateSet('Filename','Replace')][string]$Action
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
    [DllImport("user32.dll")] public static extern bool IsWindow(IntPtr window);
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr window);
    [DllImport("user32.dll")] public static extern bool PostMessageW(IntPtr window, uint message, IntPtr wParam, IntPtr lParam);
    [DllImport("user32.dll")] public static extern bool IsChild(IntPtr parent, IntPtr window);
    [DllImport("user32.dll")] public static extern IntPtr GetWindow(IntPtr window, uint relation);
    [DllImport("user32.dll")] public static extern IntPtr GetAncestor(IntPtr window, uint relation);
}
'@
$dialog = [IntPtr]$DialogHandle
if ($Action -eq 'Replace' -and ![PickerWindow]::IsWindow($dialog)) { exit 0 }
$root = [System.Windows.Automation.AutomationElement]::FromHandle([IntPtr]$DialogHandle)
if ($root.Current.ProcessId -ne $ApplicationId) { exit 2 }

$descendants = [System.Windows.Automation.TreeScope]::Descendants
if ($Action -eq 'Replace') {
    $deadline = [DateTime]::UtcNow.AddSeconds(12)
    $title = [System.Windows.Automation.PropertyCondition]::new(
        [System.Windows.Automation.AutomationElement]::NameProperty, 'Confirm Save As')
    $appRoot = [PickerWindow]::GetAncestor($dialog, 3) # GA_ROOTOWNER
    $desktop = [System.Windows.Automation.AutomationElement]::RootElement
    $target = [IntPtr]::Zero
    $mnemonicSent = $false
    do {
        Start-Sleep -Milliseconds 100
        if (![PickerWindow]::IsWindow($dialog)) { exit 0 }
        if ($target -ne [IntPtr]::Zero -and ![PickerWindow]::IsWindowVisible($target)) { exit 0 }
        $state = @{ titleMatches = 0; ownedDialogs = 0; modalHandle = 0; dialogEnabled = 0;
                    taskButton = [int]($target -ne [IntPtr]::Zero); mnemonic = [int]$mnemonicSent }
        # An owned popup can appear as a desktop child or in the Save dialog's UIA tree.
        $candidates = @(foreach ($item in $desktop.FindAll([System.Windows.Automation.TreeScope]::Children, $title)) { $item }
                        foreach ($item in $root.FindAll($descendants, $title)) { $item })
        $active = [PickerWindow]::GetForegroundWindow()
        if ($active -eq $dialog -or [PickerWindow]::GetAncestor($active, 3) -ne $appRoot) {
            $active = [PickerWindow]::GetLastActivePopup($appRoot)
        }
        if ($active -ne [IntPtr]::Zero -and $active -ne $dialog -and $active -ne $appRoot) {
            $candidates += [System.Windows.Automation.AutomationElement]::FromHandle($active)
        }
        foreach ($candidate in $candidates) {
            if ($candidate.Current.ProcessId -ne $ApplicationId -or $candidate.Current.Name -ne 'Confirm Save As') { continue }
            $state.titleMatches = 1
            $modal = [IntPtr]$candidate.Current.NativeWindowHandle
            if ($modal -eq [IntPtr]::Zero -or $modal -eq $dialog -or $modal -eq $appRoot) { continue }
            $top = [PickerWindow]::GetAncestor($modal, 2) # A title bar can expose its own HWND.
            if ($top -ne $dialog -and $top -ne $appRoot) { $modal = $top }
            if (![PickerWindow]::IsWindowVisible($modal)) { continue }
            $actual = [System.Windows.Automation.AutomationElement]::FromHandle($modal)
            if ($actual.Current.ProcessId -ne $ApplicationId -or $actual.Current.Name -ne 'Confirm Save As') { continue }
            $state.modalHandle = 1
            $owned = [PickerWindow]::IsChild($dialog, $modal)
            for ($owner = [PickerWindow]::GetWindow($modal, 4); $owner -ne [IntPtr]::Zero; $owner = [PickerWindow]::GetWindow($owner, 4)) {
                if ($owner -eq $dialog) { $owned = $true; break }
            }
            if (!$owned) { continue }
            $state.ownedDialogs = 1
            if (![PickerWindow]::IsWindowEnabled($modal)) { continue }
            $state.dialogEnabled = 1
            if ($target -eq [IntPtr]::Zero) {
                # TDM_CLICK_BUTTON, IDYES. Only the verified confirmation HWND receives it.
                if ([PickerWindow]::PostMessageW($modal, 0x466, [IntPtr]6, [IntPtr]::Zero)) {
                    $target = $modal
                    $sentAt = [DateTime]::UtcNow
                }
            } elseif ($modal -eq $target -and !$mnemonicSent -and ([DateTime]::UtcNow - $sentAt).TotalMilliseconds -gt 500) {
                # Standard dialogs handle their English Yes mnemonic through WM_SYSCHAR.
                $mnemonicSent = [PickerWindow]::PostMessageW($modal, 0x106, [IntPtr]121, [IntPtr]0x20150001)
            }
        }
    } while ([DateTime]::UtcNow -lt $deadline)
    Write-Output ($state | ConvertTo-Json -Compress)
    exit 4
}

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
