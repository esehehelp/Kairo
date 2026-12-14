$ErrorActionPreference = 'Stop'
$bin = Join-Path $env:LOCALAPPDATA 'Programs\kairo'
$state = Join-Path $env:LOCALAPPDATA 'kairo'
$logs = Join-Path $state 'logs'
$exe = Join-Path $bin 'kairo-agent.exe'
$cfg = Join-Path $env:APPDATA 'kairo\agent.toml'
$hold = Join-Path $state 'agent-supervisor.hold'
$alive = Join-Path $state 'agent.alive'
$env:KAIRO_AGENT_ALIVE = $alive
$staleAfter = [TimeSpan]::FromMinutes(5)
$staleFor = [TimeSpan]::FromMinutes(2)
$holdFor = [TimeSpan]::FromMinutes(5)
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
function Test-Stale($seen, $started, [datetime]$now) {
  return [bool]($seen -and $started -and $seen.LastWriteTime -gt $started -and ($now - $seen.LastWriteTime) -gt $staleAfter)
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
$staleSince = $null
$lastRound = Get-Date
Log "supervisor started (agent=$($found.ProcessId))"
while ($true) {
  try {
  $now = Get-Date
  if (($now - $lastRound) -gt [TimeSpan]::FromMinutes(1)) { $staleSince = $null }
  $lastRound = $now
  if ((Get-Date) -gt $swept.AddHours(1)) {
    $swept = Get-Date
    Remove-OldLogs
  }
  $holding = Get-Item $hold -ErrorAction SilentlyContinue
  if ($holding -and ($now - $holding.LastWriteTime) -gt $holdFor) {
    Log ("hold file left since {0:o}, longer than a replace takes; removed, and the agent starts again" -f $holding.LastWriteTime)
    Remove-Item $hold -Force -ErrorAction SilentlyContinue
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
      $staleSince = $null
    }
    if ($running -and $agent) {
      $seen = Get-Item $alive -ErrorAction SilentlyContinue
      $started = try { $agent.StartTime } catch { $null }
      if (-not (Test-Stale $seen $started $now)) {
        $staleSince = $null
      } elseif (-not $staleSince) {
        $staleSince = $now
      } elseif (($now - $staleSince) -ge $staleFor) {
        Log ("agent pid {0} has shown no progress since {1:o}; stopping it to start it again" -f $agent.Id, $seen.LastWriteTime)
        Stop-Process -Id $agent.Id -Force -ErrorAction SilentlyContinue
        $null = $agent.WaitForExit(30000)
        $staleSince = $null
        $running = $null
      }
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
