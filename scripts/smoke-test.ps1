param(
    [string]$BaseUrl = "http://localhost:8094"
)

$ErrorActionPreference = "Stop"

$created = Invoke-RestMethod -Method Post -Uri "$BaseUrl/transactions" `
  -ContentType "application/json" `
  -Body '{"user_id":"demo-user","amount":42.50,"currency":"USD"}'

Start-Sleep -Seconds 3

$flow = Invoke-RestMethod -Method Get -Uri "$BaseUrl/transactions/$($created.transaction_id)/flow"
$evaluation = Invoke-RestMethod -Method Post -Uri "$BaseUrl/anomalies/evaluate" `
  -ContentType "application/json" `
  -Body (@{ transaction_id = $created.transaction_id; window_minutes = 15 } | ConvertTo-Json)

[PSCustomObject]@{
  transaction = $created
  event_count = $flow.flow.Count
  anomalies = $evaluation.findings.Count
} | ConvertTo-Json -Depth 8
