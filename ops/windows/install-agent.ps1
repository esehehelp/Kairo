param([Parameter(Mandatory)][string]$New, [switch]$Adopting)
$ErrorActionPreference = 'Stop'
$bin = Join-Path $env:LOCALAPPDATA 'Programs\kairo'
$state = Join-Path $env:LOCALAPPDATA 'kairo'
$cfg = Join-Path $env:APPDATA 'kairo\agent.toml'
New-Item -ItemType Directory -Force $bin, (Join-Path $state 'logs') | Out-Null
$log = Join-Path $state 'logs\install-agent.log'
function Log($m) { "$(Get-Date -Format o) $m" | Tee-Object -FilePath $log -Append }
if (-not (Test-Path $cfg)) { Log "refused: $cfg is missing"; exit 1 }
$version = (& $New version 2>$null | Select-Object -First 1)
if ($version -notmatch '^kairo cli [0-9a-f]{12}$') { Log "refused: unexpected build $version"; exit 1 }
$node = if ((Get-Content $cfg -Raw) -match '(?ms)^\[node\]\s*\r?\n.*?^id\s*=\s*"([^"]+)"') { $Matches[1] } else { throw "no [node] id in $cfg" }
if ([System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value -eq 'S-1-5-18') { Log 'refused: run as the user the agent runs as, not SYSTEM'; exit 1 }
$cli = Get-Command kairo -ErrorAction SilentlyContinue
$status = if ($cli) { & kairo resource status --json } else { $null }
$why = if ($cli) { "kairo resource status: exit $LASTEXITCODE" } else { 'kairo is not on PATH' }
$resources = if ($cli -and $LASTEXITCODE -eq 0 -and $status) { ($status | Out-String | ConvertFrom-Json).resources } else { $null }
if ($null -eq $resources -and -not $Adopting) { Log "refused: the leases of $node not read ($why; with -Adopting the new agent adopts whatever runs here)"; exit 1 }
$held = @($resources | Where-Object { $_.node_id -eq $node -and $_.derived_state -in 'leased', 'reserved' })
if ($held.Count) { Log "refused: $node holds leases ($(($held | ForEach-Object { $_.stable_identity }) -join ', ')); install when nothing runs here"; exit 1 }

Stop-ScheduledTask -TaskName 'kairo-agent' -ErrorAction SilentlyContinue
foreach ($p in @(Get-CimInstance Win32_Process -Filter "Name='pwsh.exe'" | Where-Object { $_.CommandLine -like '*supervise-agent.ps1*' })) {
  Stop-Process -Id $p.ProcessId -Force
  Log "stopped supervisor pid $($p.ProcessId)"
}
foreach ($p in @(Get-CimInstance Win32_Process -Filter "Name='kairo-agent.exe'" | Where-Object { $_.CommandLine -like '* agent --config *' })) {
  Stop-Process -Id $p.ProcessId -Force
  Wait-Process -Id $p.ProcessId -Timeout 30 -ErrorAction SilentlyContinue
  Log "stopped agent pid $($p.ProcessId)"
}
Copy-Item (Join-Path $PSScriptRoot 'supervise-agent.ps1') (Join-Path $bin 'supervise-agent.ps1') -Force
$exe = Join-Path $bin 'kairo-agent.exe'
if (Test-Path $exe) { Move-Item $exe (Join-Path $bin "kairo-agent-before-$(Get-Date -Format yyyyMMddHHmmss).exe") -Force }
Copy-Item $New $exe -Force
$linuxNew = $New -replace '\.exe$', '-linux'
if (Test-Path $linuxNew) {
  Copy-Item $linuxNew (Join-Path $bin 'kairo-linux') -Force
  Log "installed $linuxNew as $(Join-Path $bin 'kairo-linux') (the init of wslc containers and the fabric in the wslc VM)"
} else {
  Log "warning: no $linuxNew beside the build: kairo-linux stays as it was, maybe of another build"
}

$pwsh = Join-Path $env:ProgramFiles 'PowerShell\7\pwsh.exe'
if (-not (Test-Path $pwsh)) { $pwsh = (Get-Command pwsh).Source }
if ($pwsh -like '*\WindowsApps\*') { Log "warning: $pwsh is an app alias, which a task that runs without a logon may not start; install PowerShell 7 (MSI)" }
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $pwsh -Argument "-NoProfile -NonInteractive -File `"$(Join-Path $bin 'supervise-agent.ps1')`""
$trigger = New-ScheduledTaskTrigger -AtStartup
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) `
  -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType S4U -RunLevel Limited
Register-ScheduledTask -TaskName 'kairo-agent' -Description 'Kairo agent supervisor' `
  -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
if (Get-ScheduledTask -TaskName 'kairo-daemon' -ErrorAction SilentlyContinue) {
  Unregister-ScheduledTask -TaskName 'kairo-daemon' -Confirm:$false
  Log 'removed the task kairo-daemon'
}
Start-ScheduledTask -TaskName 'kairo-agent'
Log "installed $version as $exe; task kairo-agent started"
