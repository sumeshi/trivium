# The Common Item Dialog may expose the Save filename only through UI Automation.
param(
    [long]$DialogHandle,
    [int]$ApplicationId,
    [string]$FixturePath
)

$ErrorActionPreference = "Stop"
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes
$root = [System.Windows.Automation.AutomationElement]::FromHandle([IntPtr]$DialogHandle)
if ($root.Current.ProcessId -ne $ApplicationId) { exit 2 }

$byHost = [System.Windows.Automation.PropertyCondition]::new(
    [System.Windows.Automation.AutomationElement]::AutomationIdProperty, "FileNameControlHost")
$byEdit = [System.Windows.Automation.PropertyCondition]::new(
    [System.Windows.Automation.AutomationElement]::ControlTypeProperty, [System.Windows.Automation.ControlType]::Edit)
$descendants = [System.Windows.Automation.TreeScope]::Descendants
$deadline = [DateTime]::UtcNow.AddSeconds(10)
do {
    $container = $root.FindFirst($descendants, $byHost)
    if ($null -ne $container) {
        $fields = @($container.FindAll($descendants, $byEdit))
        if ($fields.Count -eq 0) { $fields = @($container) }
    } else {
        # English GitHub runner. Exclude the separate search and location fields.
        $fields = @($root.FindAll($descendants, $byEdit) | Where-Object {
            ($_.Current.Name -replace '[&:]', '').Trim() -eq 'File name'
        })
    }
    if ($fields.Count -eq 1 -and $fields[0].Current.IsEnabled) {
        $value = $null
        if ($fields[0].TryGetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern, [ref]$value) -and
                !$value.Current.IsReadOnly) {
            $value.SetValue($FixturePath)
            if ($value.Current.Value -ceq $FixturePath) { exit 0 }
            exit 3
        }
    }
    Start-Sleep -Milliseconds 100
} while ([DateTime]::UtcNow -lt $deadline)

# Only a bounded match count is published, never filenames, titles or values.
Write-Output $fields.Count
exit 4
