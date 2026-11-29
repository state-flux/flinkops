# 真实执行生命周期动作：Savepoint → 重启 → 挂起 → 无状态启动
# 用平台自己的 API（与 UI 按钮同一条链路），逐个作业串行执行并打印每步结果。
# 安全边界：不删除作业、不改镜像（upgrade 用当前镜像 + upgradeMode=stateless）。
param(
  [string]$Base = "http://127.0.0.1:8080",
  [string[]]$Jobs = @("ant-data-supplier-api-data-etl", "ant-xhs-etl", "api-six-log-etl", "aweme-info-work")
)

$ErrorActionPreference = "Continue"
$s = New-Object Microsoft.PowerShell.Commands.WebRequestSession
$null = Invoke-WebRequest -Uri "$Base/api/login" -Method POST -Body '{"username":"admin","password":"admin"}' -ContentType "application/json" -WebSession $s -UseBasicParsing
$csrf = ($s.Cookies.GetCookies($Base) | Where-Object { $_.Name -eq "flinkops_csrf" }).Value
$H = @{ "X-CSRF-Token" = $csrf }

function Call($method, $path, $body) {
  $args = @{ Uri = "$Base$path"; Method = $method; WebSession = $s; UseBasicParsing = $true; TimeoutSec = 300; Headers = $H }
  if ($body) { $args.Body = $body; $args.ContentType = "application/json" }
  try { return @{ ok = $true; body = (Invoke-WebRequest @args).Content } }
  catch { return @{ ok = $false; code = $_.Exception.Response.StatusCode.value__; msg = ($_.ErrorDetails.Message -replace "`n", " ") } }
}

function Detail($job) { (Call GET "/api/jobs/local/flink/$job" $null).body | ConvertFrom-Json }

foreach ($job in $Jobs) {
  Write-Output "==================== $job ===================="
  $d0 = Detail $job
  Write-Output ("初始: state={0} restartNonce={1} upgradeMode={2} jobId={3}" -f $d0.summary.state, $d0.summary.restartNonce, $d0.summary.upgradeMode, $d0.summary.jobId)

  # 1) Savepoint（真的打）
  $sp = Call POST "/api/jobs/local/flink/$job/savepoint" "{}"
  Write-Output ("1) savepoint -> {0}" -f $(if ($sp.ok) { $sp.body } else { "FAIL $($sp.code) $($sp.msg)" }))
  $snapName = $null
  if ($sp.ok) { $snapName = ($sp.body | ConvertFrom-Json).snapshot }
  if ($snapName) {
    $final = "?"
    for ($i = 0; $i -lt 40; $i++) {
      Start-Sleep -Seconds 3
      $snaps = (Call GET "/api/snapshots?cluster=local" $null).body | ConvertFrom-Json
      $me = $snaps.items | Where-Object { $_.name -eq $snapName } | Select-Object -First 1
      if ($me) { $final = $me.state; if ($final -in @("COMPLETED", "FAILED", "ABANDONED")) { break } }
    }
    Write-Output ("   snapshot {0} -> {1}" -f $snapName, $final)
  }

  # 2) 原地重启（restartNonce+1，重建 JM）
  $rs = Call POST "/api/jobs/local/flink/$job/restart" $null
  Write-Output ("2) restart -> {0}" -f $(if ($rs.ok) { $rs.body } else { "FAIL $($rs.code) $($rs.msg)" }))
  for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 3
    $d = Detail $job
    if ($d.summary.restartNonce -gt $d0.summary.restartNonce -and $d.summary.state -eq "RUNNING" -and $d.summary.jobId) { break }
  }
  $d1 = Detail $job
  Write-Output ("   之后: state={0} restartNonce={1} jobId={2}" -f $d1.summary.state, $d1.summary.restartNonce, $d1.summary.jobId)

  # 3) 挂起（真的停）
  $st = Call POST "/api/jobs/local/flink/$job/state" '{"running":false}'
  Write-Output ("3) suspend -> {0}" -f $(if ($st.ok) { $st.body } else { "FAIL $($st.code) $($st.msg)" }))
  for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 3
    $d = Detail $job
    if ($d.summary.state -in @("SUSPENDED", "FINISHED")) { break }
  }
  $d2 = Detail $job
  Write-Output ("   之后: state={0}" -f $d2.summary.state)

  # 4) 启动（= UI 的"启动"按钮，走 /state {running:true}）
  #    注：先试过用 /upgrade 同镜像重启，被预检以 IMAGE_CHANGED 正确拒绝（这本身是个好行为），
  #    所以恢复用 state 接口；upgradeMode 保持作业自身配置（stateless 的作业即无状态启动）。
  $up = Call POST "/api/jobs/local/flink/$job/state" '{"running":true}'
  Write-Output ("4) start -> {0}" -f $(if ($up.ok) { $up.body } else { "FAIL $($up.code) $($up.msg)" }))
  for ($i = 0; $i -lt 40; $i++) {
    Start-Sleep -Seconds 5
    $d = Detail $job
    if ($d.summary.state -eq "RUNNING" -and $d.summary.jobId) { break }
  }
  $d3 = Detail $job
  Write-Output ("   最终: state={0} jobId={1} upgradeMode={2} restartNonce={3}" -f $d3.summary.state, $d3.summary.jobId, $d3.summary.upgradeMode, $d3.summary.restartNonce)
}
