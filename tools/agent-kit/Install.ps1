param(
 [Parameter(Mandatory)][ValidateSet('Build','Fresh','Copy','Check','Detach')][string]$Action,
 [string]$Ini='C:\tools\pvz_config.ini',[string]$Previous,[switch]$RegisterHost,
 [string]$Python='python.exe'
)
$ErrorActionPreference='Stop'
Set-StrictMode -Version Latest
$identity=[Security.Principal.WindowsIdentity]::GetCurrent()
$sid=$identity.User.Value
if(([Security.Principal.WindowsPrincipal]$identity).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)){throw 'Use the limited Operator session'}
$root=$PSScriptRoot
$hostName='local.scheduler.edge_diagnostics_test'
$key="HKCU:\Software\Microsoft\Edge\NativeMessagingHosts\$hostName"
$manifest="$root\manifest.json"
$exe="$root\host.exe"
$py="$root\venv\Scripts\python.exe"
$stop="$root\STOP"
if($Action -eq 'Detach'){
    if(!(Test-Path -LiteralPath $stop)){throw 'STOP required'}
    if(Test-Path -LiteralPath $key){
        $k=Get-Item -LiteralPath $key
        if($k.GetValue('') -ne $manifest -or $k.ValueCount -ne 1 -or $k.SubKeyCount){throw 'Foreign host'}
        Remove-Item -LiteralPath $key
    }
    return
}
function Assert-Private([string]$Path) {
    $item=Get-Item -LiteralPath $Path
    if($item.Attributes -band [IO.FileAttributes]::ReparsePoint){throw 'Redirected path'}
    $acl=Get-Acl -LiteralPath $Path
    $allowed=@($sid,'S-1-5-18','S-1-5-32-544')
    if($acl.GetOwner([Security.Principal.SecurityIdentifier]).Value -notin $allowed){throw 'Unexpected owner'}
    foreach($rule in $acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])){
        if($rule.AccessControlType -eq 'Allow' -and $rule.IdentityReference.Value -notin $allowed -and
           !($rule.PropagationFlags -band [Security.AccessControl.PropagationFlags]::InheritOnly)){throw 'Non-private ACL'}
    }
}
Assert-Private $root
if(!(Test-Path -LiteralPath $stop)){
    if($Action -ne 'Build' -or (Test-Path -LiteralPath $py)){throw 'Offline only: STOP required'}
    New-Item -ItemType File -Path $stop | Out-Null
}
foreach($entry in (Get-Content -LiteralPath "$root\SHA256SUMS")){
    $hash,$file=$entry -split '  ',2
    if($hash -notmatch '^[a-f0-9]{64}$' -or (Get-FileHash -LiteralPath "$root\$file").Hash -ne $hash){throw 'Kit checksum mismatch'}
}
if(![IO.Path]::IsPathRooted($Ini) -or $Ini.StartsWith('\\')){throw 'Use a local absolute INI'}
$env:PVZ_CONFIG_PATH=$Ini
$env:PYTHONDONTWRITEBYTECODE='1'
Set-Location -LiteralPath "$root\repo"
if(Test-Path -LiteralPath $exe){
    $pin='start.EnvironmentVariables["PVZ_CONFIG_PATH"]=@"'+$Ini.Replace('"','""')+'";'
    if(![IO.File]::ReadAllText("$root\launcher.cs").Contains($pin)){throw 'Build for another INI path'}
}
if($Action -eq 'Build'){
    if(!(Test-Path -LiteralPath $py)){
        & $Python -I -m venv "$root\venv"
        if($LASTEXITCODE){throw 'venv'}
    }
    & $py -I -c "import sys;sys.exit(not (sys.version_info[:2]==(3,13) and sys.maxsize>2**32))"
    if($LASTEXITCODE){throw 'Use x64 CPython 3.13'}
    & $py -I -m pip --isolated install --disable-pip-version-check --no-index --find-links "$root\wheels" --require-hashes -r "$root\requirements.lock"
    if($LASTEXITCODE){throw 'Offline dependencies'}
    foreach($name in 'logs','reports'){[void][IO.Directory]::CreateDirectory("$root\repo\$name")}
    if(!(Test-Path -LiteralPath $exe)){
        $src=[IO.File]::ReadAllText("$root\repo\docs\edge-sqlite\native\host.cs")
        $src=$src.Replace('start.UseShellExecute = false;',('start.UseShellExecute = false; start.EnvironmentVariables["PVZ_CONFIG_PATH"]=@"'+$Ini.Replace('"','""')+'";'))
        $cs="$root\launcher.cs"
        [IO.File]::WriteAllText($cs,$src,[Text.Encoding]::UTF8)
        & "$env:SystemRoot\Microsoft.NET\Framework64\v4.0.30319\csc.exe" /nologo /target:exe "/out:$exe" $cs
        if($LASTEXITCODE){throw 'Native host build'}
    }
    (Get-FileHash -LiteralPath $exe).Hash.ToLowerInvariant()
    return
}
Assert-Private $Ini
if([IO.Path]::GetFullPath($Ini).StartsWith("$root\",[StringComparison]::OrdinalIgnoreCase)){throw 'External INI required'}
$raw=& $py -B -m scheduler_runner.agent.installation plan --offline
if($LASTEXITCODE){throw 'Registration refused'}
$plan=$raw | ConvertFrom-Json
foreach($p in @($plan.state,$plan.profile)+@($plan.secrets)){
    Assert-Private $p
    if([IO.Path]::GetFullPath($p).StartsWith("$root\",[StringComparison]::OrdinalIgnoreCase)){throw 'External state required'}
}
foreach($db in @($plan.camera,'health.sqlite','edge.sqlite')){
    $file=Join-Path $plan.state $db
    if(Test-Path -LiteralPath $file){Assert-Private $file}
}
if($plan.web){
    Assert-Private $plan.config
    if($plan.rclone -ne "$root\bin\rclone.exe"){throw 'Pinned portable rclone required'}
}
$created=$false
try {
    if($plan.origin){
        if($plan.host -ne $exe -or $plan.home -ne $env:USERPROFILE -or (Get-FileHash -LiteralPath $exe).Hash -cne $plan.sha.ToUpperInvariant()){throw 'Host binding'}
        if(Test-Path -LiteralPath $key){
            if((Get-Item -LiteralPath $key).GetValue('') -ne $manifest){throw 'Foreign HKCU host'}
        }else{
            if(!$RegisterHost){throw 'Explicit -RegisterHost required'}
            $doc=@{name=$hostName;description='Scheduler Edge';path=$exe;type='stdio';allowed_origins=@($plan.origin)}
            [IO.File]::WriteAllText($manifest,($doc | ConvertTo-Json -Compress),[Text.UTF8Encoding]::new($false))
            $parent=[Microsoft.Win32.Registry]::CurrentUser.CreateSubKey('Software\Microsoft\Edge\NativeMessagingHosts')
            $parent.Dispose()
            New-Item -Path $key -ErrorAction Stop | Out-Null
            $created=$true
            Set-Item -LiteralPath $key -Value $manifest
        }
    }
    $params=@($Action.ToLowerInvariant())
    if($Action -eq 'Copy'){
        if(!$Previous){throw 'Previous state required'}
        $params+=@('--previous',$Previous)
    }
    & $py -B -m scheduler_runner.agent.installation @params
    if($LASTEXITCODE){throw 'State validation failed'}
    . "$root\Tasks.ps1"
    [void][IO.Directory]::CreateDirectory("$root\tasks")
    Write-AgentTasks $sid $Ini $plan.state $plan.camera "$root\tasks" -Allowed $plan.tasks
    Write-Output 'Prepared only. STOP remains in place. XML disabled.'
} catch {
    if($created -and (Get-Item -LiteralPath $key).GetValue('') -eq $manifest){Remove-Item -LiteralPath $key}
    throw
}
