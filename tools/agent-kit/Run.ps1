param([Parameter(Mandatory)][ValidateSet('RegisteredCameraCollect','RegisteredCameraSend','RegisteredHealthCollect','RegisteredHealthSend','RegisteredEdgeCatchUp','WebDAVShadowCopy')][string]$Task,
      [Parameter(Mandatory)][string]$Ini,[Parameter(Mandatory)][string]$State,[Parameter(Mandatory)][string]$Camera)
$ErrorActionPreference='Stop'
if(Test-Path -LiteralPath "$PSScriptRoot\STOP"){exit 0}
$now=(Get-Date).TimeOfDay
if($now -lt [TimeSpan]'09:00:00' -or $now -ge [TimeSpan]'21:25:00'){exit 0}
if($Task -like '*Send' -and (Test-Path -LiteralPath "$PSScriptRoot\SEND_STOP")){exit 0}
$env:PVZ_CONFIG_PATH=$Ini
$env:PYTHONDONTWRITEBYTECODE='1'
Set-Location -LiteralPath "$PSScriptRoot\repo"
$py="$PSScriptRoot\venv\Scripts\python.exe"
if($Task -ne 'WebDAVShadowCopy'){
    $plan = & $py -B -m scheduler_runner.agent.installation plan
    if($LASTEXITCODE){throw 'Registration refused'}
    $plan=$plan | ConvertFrom-Json
    if($plan.state -ne $State -or $plan.camera -ne $Camera){throw 'State path changed'}
    $db = if($Task -like '*Health*'){'health.sqlite'}elseif($Task -like '*Edge*'){'edge.sqlite'}else{$Camera}
    if(!(Test-Path -LiteralPath (Join-Path $State $db) -PathType Leaf)){throw 'Queue missing'}
}
& $py -B -m scheduler_runner.runner --user operator --task $Task
exit $LASTEXITCODE
