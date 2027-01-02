# Generate only. No registration, activation or change to the hourly group.
function Write-AgentTasks([string]$Sid,[string]$Ini,[string]$State,[string]$Camera,[string]$Out,
                          [Parameter(Mandatory)][AllowEmptyCollection()][string[]]$Allowed) {
    $specs = @(
        @('RegisteredCameraCollect','09:45',60,661,4,''),
        @('RegisteredHealthCollect','13:15',0,0,5,''),
        @('RegisteredCameraSend','09:02',5,740,3,'PT2M'),
        @('RegisteredHealthSend','09:04',5,740,3,'PT4M'),
        @('RegisteredEdgeCatchUp','09:05',720,721,4,'PT3M'),
        @('WebDAVShadowCopy','09:10',30,661,33,'')
    )
    $esc = {param($s) [Security.SecurityElement]::Escape($s)}
    $exe = & $esc "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe"
    $cwd = & $esc $PSScriptRoot
    foreach($spec in $specs){
        $task,$at,$interval,$minutes,$limit,$delay = $spec
        $path = Join-Path $Out "Scheduler-$task.xml"
        if($task -notin $Allowed){
            # Drop only this kit's obsolete XML from the staging directory.
            if(Test-Path -LiteralPath $path -PathType Leaf){Remove-Item -LiteralPath $path}
            continue
        }
        $repeat = if($interval){"<Repetition><Interval>PT${interval}M</Interval><Duration>PT${minutes}M</Duration><StopAtDurationEnd>false</StopAtDurationEnd></Repetition>"}else{''}
        $login = if($delay){"<LogonTrigger><Enabled>true</Enabled><UserId>$Sid</UserId><Delay>$delay</Delay></LogonTrigger>"}else{''}
        $arguments = & $esc ('-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy RemoteSigned -File "{0}\Run.ps1" -Task {1} -Ini "{2}" -State "{3}" -Camera {4}' -f $PSScriptRoot,$task,$Ini,$State,$Camera)
        $xml = @"
<Task version="1.3" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
<Triggers>$login<CalendarTrigger>$repeat<StartBoundary>2026-01-01T${at}:00</StartBoundary><Enabled>true</Enabled><ScheduleByDay><DaysInterval>1</DaysInterval></ScheduleByDay></CalendarTrigger></Triggers>
<Principals><Principal id="Operator"><UserId>$Sid</UserId><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals>
<Settings><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy><StartWhenAvailable>false</StartWhenAvailable><Enabled>false</Enabled><ExecutionTimeLimit>PT${limit}M</ExecutionTimeLimit></Settings>
<Actions Context="Operator"><Exec><Command>$exe</Command><Arguments>$arguments</Arguments><WorkingDirectory>$cwd</WorkingDirectory></Exec></Actions></Task>
"@
        [void]([xml]$xml)
        [IO.File]::WriteAllText($path,$xml,[Text.Encoding]::Unicode)
    }
}
