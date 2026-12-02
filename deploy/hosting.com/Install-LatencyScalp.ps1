param(
    [string]$Target,
    [string]$Port,
    [switch]$KeepOpen
)

$ErrorActionPreference = 'Stop'

function Get-SshInstallArguments([string]$Destination, [string]$SshPort) {
    $Destination = ([string]$Destination).Trim()
    $SshPort = ([string]$SshPort).Trim()
    if ($Destination -notmatch '^(?:[a-zA-Z0-9_][a-zA-Z0-9_.-]*@)?[^\s@]+$') {
        throw 'Enter an SSH alias, public IPv4 address, or user@hostname.'
    }
    $server = ($Destination -split '@')[-1]
    $address = $null
    $ipv6 = $server.Contains(':') -and [System.Net.IPAddress]::TryParse($server, [ref]$address) -and
        $address.AddressFamily -eq [System.Net.Sockets.AddressFamily]::InterNetworkV6 -and $server -notlike '*%*'
    if (-not $ipv6 -and $server -notmatch '^[a-zA-Z0-9][a-zA-Z0-9_.-]*$') {
        throw 'Enter a valid SSH hostname, IP address, or config alias.'
    }
    if ($SshPort -and ($SshPort -notmatch '^[0-9]{1,5}$' -or [int]$SshPort -lt 1 -or [int]$SshPort -gt 65535)) {
        throw 'Enter a port from 1 to 65535 or leave it blank to use SSH settings.'
    }

    $arguments = @('-t')
    if ($SshPort) { $arguments += @('-p', $SshPort) }
    $payload = [Convert]::ToBase64String([System.IO.File]::ReadAllBytes((Join-Path $PSScriptRoot 'remote-install.sh')))
    $remote = "bash -o pipefail -c 'printf %s $payload | base64 -d | bash'"
    $arguments + @('--', $Destination, $remote)
}

if ($MyInvocation.InvocationName -eq '.') { return }

$ssh = Get-Command ssh.exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
if ($Target) {
    if (-not $ssh) { throw 'Install the Windows OpenSSH Client and try again.' }
    $sshArguments = Get-SshInstallArguments $Target $Port
    & $ssh.Source @sshArguments
    $status = $LASTEXITCODE
    if ($status -eq 0) {
        Write-Host 'Installer completed. Look above for the dashboard URL and setup code.'
    } else {
        Write-Host "SSH or the installer exited with code $status. Review the message above before retrying." -ForegroundColor Red
    }
    if ($KeepOpen) { $null = Read-Host 'Press Enter to close' }
    exit $status
}

Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing
[System.Windows.Forms.Application]::EnableVisualStyles()

$window = New-Object System.Windows.Forms.Form
$window.Text = 'Install LatencyScalp on hosting.com'
$window.ClientSize = New-Object System.Drawing.Size(510, 258)
$window.StartPosition = 'CenterScreen'
$window.FormBorderStyle = 'FixedDialog'
$window.MaximizeBox = $false
$window.Font = New-Object System.Drawing.Font('Segoe UI', 10)

$description = New-Object System.Windows.Forms.Label
$description.SetBounds(18, 18, 474, 54)
$description.Text = 'Install on an existing self-managed Linux VPS. Use an SSH config alias or enter the same login you use with OpenSSH.'

$targetLabel = New-Object System.Windows.Forms.Label
$targetLabel.SetBounds(18, 78, 308, 26)
$targetLabel.Text = 'SSH alias or user@host'
$targetBox = New-Object System.Windows.Forms.TextBox
$targetBox.SetBounds(18, 106, 308, 29)
$targetBox.AccessibleName = $targetLabel.Text

$portLabel = New-Object System.Windows.Forms.Label
$portLabel.SetBounds(345, 78, 147, 26)
$portLabel.Text = 'SSH port (optional)'
$portBox = New-Object System.Windows.Forms.TextBox
$portBox.SetBounds(345, 106, 147, 29)
$portBox.AccessibleName = $portLabel.Text

$feedback = New-Object System.Windows.Forms.Label
$feedback.SetBounds(18, 151, 474, 48)
$feedback.Text = 'A terminal opens for SSH and sudo prompts. Keep it open to see the dashboard URL and setup code.'

$install = New-Object System.Windows.Forms.Button
$install.SetBounds(300, 209, 192, 32)
$install.Text = 'Install LatencyScalp'
$window.AcceptButton = $install
$launcherPath = $PSCommandPath

$install.Add_Click({
    try {
        if (-not $ssh) { throw 'Install the Windows OpenSSH Client and try again.' }
        $destination = $targetBox.Text.Trim()
        $portOverride = $portBox.Text.Trim()
        $null = Get-SshInstallArguments $destination $portOverride
        $console = @('-NoProfile', '-ExecutionPolicy', 'RemoteSigned', '-File', ('"' + $launcherPath + '"'), '-Target', $destination, '-KeepOpen')
        if ($portOverride) { $console += @('-Port', $portOverride) }
        Start-Process -FilePath (Join-Path $PSHOME 'powershell.exe') -ArgumentList $console
        $window.Close()
    } catch {
        $feedback.Text = $_.Exception.Message
        $feedback.ForeColor = [System.Drawing.Color]::DarkRed
    }
})

$window.Controls.AddRange(@($description, $targetLabel, $targetBox, $portLabel, $portBox, $feedback, $install))
$window.Add_Shown({ $targetBox.Focus() })
try {
    [void]$window.ShowDialog()
} finally {
    $window.Dispose()
}
