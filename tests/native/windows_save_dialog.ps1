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
    $buttons = [System.Windows.Automation.PropertyCondition]::new(
        [System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Button)
    $text = [System.Windows.Automation.PropertyCondition]::new(
        [System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Text)
    $basename = [IO.Path]::GetFileName($FixturePath)
    $appRoot = [PickerWindow]::GetAncestor($dialog, 3) # GA_ROOTOWNER
    do {
        Start-Sleep -Milliseconds 100
        # The Shell can finish without an additional prompt. The caller still verifies its result.
        if (![PickerWindow]::IsWindow($dialog)) { exit 0 }
        $state = @{ sameOwner = 0; ownedDialogs = 0; titleMatches = 0; expectedFile = 0; yesButtons = 0; noButtons = 0 }
        $active = [PickerWindow]::GetForegroundWindow()
        if ($active -eq $dialog -or [PickerWindow]::GetAncestor($active, 3) -ne $appRoot) {
            $active = [PickerWindow]::GetLastActivePopup($appRoot)
        }
        if ($active -eq [IntPtr]::Zero -or [PickerWindow]::GetAncestor($active, 3) -ne $appRoot) { continue }
        $candidate = [System.Windows.Automation.AutomationElement]::FromHandle($active)
        if ($candidate.Current.ProcessId -ne $ApplicationId) { continue }
        $state.sameOwner = 1
        $owned = ($active -eq $dialog -or [PickerWindow]::IsChild($dialog, $active))
        for ($owner = [PickerWindow]::GetWindow($active, 4); $owner -ne [IntPtr]::Zero; $owner = [PickerWindow]::GetWindow($owner, 4)) {
            if ($owner -eq $dialog) { $owned = $true; break }
        }
        $state.ownedDialogs = [int]$owned
        if ($candidate.Current.Name -eq 'Confirm Save As') {
            $state.titleMatches = 1
        } else {
            $nested = $candidate.FindFirst($descendants, $title)
            if ($null -ne $nested) {
                $state.titleMatches = 1
                if ($nested.Current.ControlType -eq [System.Windows.Automation.ControlType]::Window) { $candidate = $nested }
            }
        }
        # A sibling modal additionally needs the known title and disabled Save.
        # A differently titled, directly owned task dialog needs the exact replacement text.
        if (!$owned -and (!$state.titleMatches -or [PickerWindow]::IsWindowEnabled($dialog))) { continue }
        if (!$owned -or !$state.titleMatches) {
            $message = @($candidate.FindAll($descendants, $text) | ForEach-Object { $_.Current.Name }) -join ' '
            if ($message.IndexOf($basename, [StringComparison]::OrdinalIgnoreCase) -lt 0 -or $message -notmatch '\breplace\b') { continue }
            $state.expectedFile = 1
        }
        $yes = @()
        foreach ($button in $candidate.FindAll($descendants, $buttons)) {
            if (!$button.Current.IsEnabled -or $button.Current.IsOffscreen) { continue }
            $label = $button.Current.Name.Replace('&','').Trim()
            if ($label -in 'Yes','Replace') { $yes += $button }
            if ($label -in 'No','Cancel') { $state.noButtons++ }
        }
        $state.yesButtons = $yes.Count
        if ($yes.Count -eq 1 -and $state.noButtons -gt 0) {
            $yes[0].GetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern).Invoke()
            exit 0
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
