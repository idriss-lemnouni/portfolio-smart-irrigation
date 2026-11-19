param(
  [string]$Python = 'python',
  [string]$RunId = ('scan-' + [Guid]::NewGuid().ToString('n').Substring(0, 10)),
  [string]$IvyCache,
  [switch]$EvidenceOnly
)
$ErrorActionPreference = 'Stop'
if ($RunId -notmatch '^[a-z0-9-]{1,35}$') { throw 'Use a lowercase replay identifier with at most 35 characters.' }
Set-Location -LiteralPath $PSScriptRoot
$run = "runs/$RunId"
if (Test-Path -LiteralPath $run) { throw 'Choose a new run ID for a complete comparison.' }
New-Item -ItemType Directory -Path $run | Out-Null
New-Item -ItemType Directory -Path 'reports' -Force | Out-Null
if (-not (Test-Path -LiteralPath '.env')) {
  $credential = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(24))
  "SCAN_DB_PASSWORD=$credential" | Set-Content -LiteralPath '.env' -Encoding ascii -NoNewline
}
if ($IvyCache -and -not (Test-Path -LiteralPath 'runs/ivy-cache')) {
  Copy-Item -LiteralPath $IvyCache -Destination 'runs/ivy-cache' -Recurse
}
function Run-Checked([scriptblock]$Action) {
  & $Action
  if ($LASTEXITCODE -ne 0) { throw "Replay failed at $Action" }
}
$topic = "observations-$RunId"
Run-Checked { & $Python study.py --events "$run/events.txt" }
Run-Checked { docker compose up -d --wait --wait-timeout 120 kafka postgres }
Run-Checked { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $topic --partitions 1 --replication-factor 1 }
$spark = @(
  'compose','run','--rm','-T','spark','--master','local[2]','--driver-memory','1g',
  '--conf','spark.ui.enabled=false','--conf','spark.jars.ivy=/workspace/runs/ivy-cache',
  '--conf','spark.jars.ivySettings=/workspace/ivysettings.xml',
  '--packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6'
)
foreach ($phase in @('first','second')) {
  Run-Checked {
    Get-Content -LiteralPath "$run/events.txt" |
      docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $topic --property 'parse.key=true'
  }
  Run-Checked { docker @spark stream.py $topic "/workspace/$run" $phase }
  Run-Checked { & $Python serve.py $RunId $phase }
}
$original = Get-Content -Raw -LiteralPath "$run/first-db.json" | ConvertFrom-Json
$retry = Get-Content -Raw -LiteralPath "$run/second-db.json" | ConvertFrom-Json
if ($original.received -ne 1488 -or $retry.received -ne 2976 -or $retry.database_rows -ne 1488 -or $retry.daily_groups -ne 62) {
  throw 'Replay counters violate the source and uniqueness contract.'
}
$hash = (Get-FileHash -LiteralPath "$run/first-daily.csv").Hash
if ($hash -ne (Get-FileHash -LiteralPath "$run/second-daily.csv").Hash) {
  throw 'Daily export changed after duplicate replay.'
}
$evidence = if ($EvidenceOnly) { "$run/replay-verification.json" } else { 'reports/replay-verification.json' }
@{first=$original; second=$retry; daily_sha256=$hash.ToLowerInvariant()} |
  ConvertTo-Json -Depth 5 | Set-Content -Encoding utf8 -LiteralPath $evidence
if (-not $EvidenceOnly) { Run-Checked { & $Python replay_chart.py } }
Write-Output "Verified the two loads. Results in $run and $evidence."
