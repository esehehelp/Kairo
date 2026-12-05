$ErrorActionPreference = 'Stop'
$bin = Join-Path $env:LOCALAPPDATA 'Programs\kairo'
$state = Join-Path $env:LOCALAPPDATA 'kairo'
$logs = Join-Path $state 'logs'
$exe = Join-Path $bin 'kairo-agent.exe'
$cfg = Join-Path $env:APPDATA 'kairo\agent.toml'
$hold = Join-Path $state 'agent-supervisor.hold'
New-Item -ItemType Directory -Force $logs | Out-Null

$mutex = New-Object System.Threading.Mutex($false, 'Global\kairo-agent-supervisor')
try { $owned = $mutex.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $owned = $true }
if (-not $owned) { exit 0 }

function Log([string]$msg) {
  try { Add-Content -Path (Join-Path $logs 'agent-supervisor.log') -Value ('{0:o} {1}' -f (Get-Date), $msg) } catch { }
}

function Remove-OldLogs {
  $old = @(Get-ChildItem -Path $logs -Filter 'agent-*.log' -File | Where-Object { $_.Name -match '^agent-\d{8}-\d{6}\.std(out|err)\.log$' } |
      Sort-Object LastWriteTime -Descending | Select-Object -Skip 6 | Where-Object { $_.LastWriteTime -lt (Get-Date).AddDays(-14) })
  foreach ($f in $old) {
    try { Remove-Item $f.FullName -Force -ErrorAction Stop } catch { }
  }
  if ($old.Count) { Log "removed $($old.Count) agent logs older than 14 days" }
}

function Find-Agent {
  Get-CimInstance Win32_Process -Filter "Name='kairo-agent.exe'" |
    Where-Object { $_.CommandLine -like '* agent --config *' -and $_.CommandLine.Contains($cfg) } | Select-Object -First 1
}

function Watch-Agent([int]$id) {
  try { $p = Get-Process -Id $id -ErrorAction Stop; $null = $p.Handle; return $p } catch { return $null }
}
function Log-Exit($p) {
  if (-not $p) { return }
  try {
    $p.WaitForExit(1000) | Out-Null
    $code = $p.ExitCode
    Log ("agent pid {0} exited with code {1} (0x{2:X8}) at {3:o}" -f $p.Id, $code, $code, $p.ExitTime)
  } catch { Log "agent pid $($p.Id) is gone; its exit code cannot be read ($($_.Exception.Message))" }
}

$starts = New-Object System.Collections.Generic.List[datetime]
$held = $false
$found = $null
try { $found = Find-Agent } catch { Log "agents not listed at start: $($_.Exception.Message)" }
$agent = if ($found) { Watch-Agent $found.ProcessId } else { $null }
$swept = [datetime]::MinValue
Log "supervisor started (agent=$($found.ProcessId))"
while ($true) {
  try {
  if ((Get-Date) -gt $swept.AddHours(1)) {
    $swept = Get-Date
    Remove-OldLogs
  }
  if (Test-Path $hold) {
    if (-not $held) { Log 'hold file present: not starting the agent' }
    $held = $true
  } else {
    if ($held) { Log 'hold file gone' }
    $held = $false
    $running = Find-Agent
    if ($running -and (-not $agent -or $agent.Id -ne $running.ProcessId)) {
      $agent = Watch-Agent $running.ProcessId
    }
    if (-not $running) {
      Log-Exit $agent
      $agent = $null
      $recent = @($starts | Where-Object { $_ -gt (Get-Date).AddMinutes(-10) })
      if ($recent.Count -ge 5) {
        Log "agent exited $($recent.Count) times in 10 minutes; waiting 5 minutes"
        Start-Sleep -Seconds 300
        $starts.Clear()
        continue
      }
      $ts = Get-Date -Format yyyyMMdd-HHmmss
      $p = Start-Process -FilePath $exe -ArgumentList "agent --config `"$cfg`"" -WorkingDirectory $state -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $logs "agent-$ts.stdout.log") `
        -RedirectStandardError (Join-Path $logs "agent-$ts.stderr.log")
      $null = $p.Handle
      $agent = $p
      $starts.Add((Get-Date))
      Log "agent not running; started pid $($p.Id) (logs agent-$ts.*)"
    }
  }
  } catch {
    Log "supervisor round failed: $($_.Exception.Message); trying again in 15 s"
  }
  Start-Sleep -Seconds 15
}
