param([Parameter(Mandatory)][string]$New, [switch]$Adopting)
$ErrorActionPreference = 'Stop'
$principal = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
  Write-Error "refused: not elevated; the agent's process cannot be read or stopped from here, so it would keep running the old build (Start-Process pwsh -Verb RunAs)"
  exit 1
}
$bin = Join-Path $env:LOCALAPPDATA 'Programs\kairo'
$state = Join-Path $env:LOCALAPPDATA 'kairo'
$exe = Join-Path $bin 'kairo-agent.exe'
$cfg = Join-Path $env:APPDATA 'kairo\agent.toml'
$hold = Join-Path $state 'agent-supervisor.hold'
$log = Join-Path $state 'logs\replace-agent.log'
function Log($m) { "$(Get-Date -Format o) $m" | Tee-Object -FilePath $log -Append }
$version = (& $New version 2>$null | Select-Object -First 1)
if ($version -notmatch '^kairo cli [0-9a-f]{12}$') { Log "refused: unexpected build $version"; exit 1 }
$node = if ((Get-Content $cfg -Raw) -match '(?ms)^\[node\]\s*\r?\n.*?^id\s*=\s*"([^"]+)"') { $Matches[1] } else { throw "no [node] id in $cfg" }
New-Item -ItemType File -Force $hold | Out-Null
try {
$cli = Get-Command kairo -ErrorAction SilentlyContinue
$status = if ($cli) { & kairo resource status --json } else { $null }
if (-not $cli) { Log 'kairo is not on PATH: the leases of this node not read' }
$resources = if ($LASTEXITCODE -eq 0 -and $status) { ($status | Out-String | ConvertFrom-Json).resources } else { $null }
if ($null -eq $resources -and -not $Adopting) {
  Remove-Item $hold -Force
  Log "refused: the leases of $node not read (kairo resource status: exit $LASTEXITCODE)"
  exit 1
}
$held = @($resources | Where-Object { $_.node_id -eq $node -and $_.derived_state -in 'leased', 'reserved' })
if ($null -eq $resources) {
  Log "the leases of $node not read (kairo resource status: exit $LASTEXITCODE); the new agent adopts whatever runs here"
} elseif ($held.Count -and $Adopting) {
  Log "$node holds leases ($(($held | ForEach-Object { $_.stable_identity }) -join ', ')); the new agent adopts their attempts"
} elseif ($held.Count) {
  Remove-Item $hold -Force
  Log "refused: $node holds leases ($(($held | ForEach-Object { $_.stable_identity }) -join ', ')); an attempt runs here"
  exit 1
}
foreach ($p in @(Get-CimInstance Win32_Process -Filter "Name='kairo-agent.exe'" | Where-Object { $_.CommandLine -like '* agent --config *' })) {
  Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
  Wait-Process -Id $p.ProcessId -Timeout 30 -ErrorAction SilentlyContinue
  Log "stopped agent pid $($p.ProcessId)"
}
$backup = Join-Path $bin "kairo-agent-before-$(Get-Date -Format yyyyMMddHHmmss).exe"
Move-Item $exe $backup -Force
$copied = $false
for ($i = 0; $i -lt 30 -and -not $copied; $i++) {
  try { Copy-Item $New $exe -Force -ErrorAction Stop; $copied = $true } catch { Start-Sleep -Seconds 1 }
}
if (-not $copied) {
  Move-Item $backup $exe -Force
  Remove-Item $hold -Force -ErrorAction SilentlyContinue
  Log "copy of $New failed; the old agent starts again"
  exit 1
}
$linuxNew = $New -replace '\.exe$', '-linux'
if (Test-Path $linuxNew) {
  $linux = Join-Path $bin 'kairo-linux'
  $place = "`$ErrorActionPreference = 'Stop'; Copy-Item -LiteralPath '$linuxNew' -Destination '$linux.new' -Force; Move-Item -LiteralPath '$linux.new' -Destination '$linux' -Force"
  $step = Start-Process pwsh -PassThru -WindowStyle Hidden -ArgumentList @('-NoProfile', '-Command', $place)
  if ($step.WaitForExit(60000) -and $step.ExitCode -eq 0) {
    Log "installed $linuxNew as $linux (the init of wslc containers)"
  } else {
    if (-not $step.HasExited) { Stop-Process -Id $step.Id -Force -ErrorAction SilentlyContinue }
    Remove-Item -LiteralPath "$linux.new" -Force -ErrorAction SilentlyContinue
    Log "$linux not replaced within a minute: the previous one stays, and the next replace tries again"
  }
}
$supervisor = Join-Path $bin 'supervise-agent.ps1'
$restart = $false
if ((Get-FileHash (Join-Path $PSScriptRoot 'supervise-agent.ps1')).Hash -ne (Get-FileHash $supervisor -ErrorAction SilentlyContinue).Hash) {
  $restart = $true
  Stop-ScheduledTask -TaskName 'kairo-agent' -ErrorAction SilentlyContinue
  foreach ($p in @(Get-CimInstance Win32_Process -Filter "Name='pwsh.exe'" | Where-Object { $_.CommandLine -like '*supervise-agent.ps1*' })) {
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
    Log "stopped supervisor pid $($p.ProcessId)"
  }
  Copy-Item (Join-Path $PSScriptRoot 'supervise-agent.ps1') $supervisor -Force
  Log "installed supervise-agent.ps1; the supervisor starts again with it"
}
Remove-Item $hold -Force -ErrorAction SilentlyContinue
if ($restart) { Start-ScheduledTask -TaskName 'kairo-agent'; $restart = $false }
$old = @(Get-ChildItem -Path $bin -Filter 'kairo-agent-before-*.exe' -File | Sort-Object Name -Descending | Select-Object -Skip 5)
$removed = 0
foreach ($f in $old) {
  try { Remove-Item $f.FullName -Force -ErrorAction Stop; $removed++ } catch { }
}
Log "$removed older agent binaries removed (the newest 5 kairo-agent-before-*.exe kept; one still running a shim stays)"
Log "installed $version as $exe; the supervisor starts it within 15 s"
} finally {
  Remove-Item $hold -Force -ErrorAction SilentlyContinue
  if ($restart) {
    try { Start-ScheduledTask -TaskName 'kairo-agent' -ErrorAction Stop; Log 'the supervisor was stopped and the replace failed: its task started again' }
    catch { Log "the supervisor was stopped and the replace failed; its task not started: $($_.Exception.Message)" }
  }
}
