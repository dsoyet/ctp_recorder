[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidateSet('deploy','start','stop','restart','status','rollback')]
    [string]$Action,
    [ValidatePattern('^[0-9a-f]{40}$')][string]$Revision,
    [string]$DataDirectory,
    [string]$ToolDirectory,
    [string]$WheelDirectory,
    [switch]$StageOnly
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$service = 'CTPRecorder'
$identity = 'NT SERVICE\CTPRecorder'
$app = Join-Path ([Environment]::GetFolderPath('ProgramFiles')) $service
$base = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) $service
$ps = Join-Path ([Environment]::SystemDirectory) 'WindowsPowerShell\v1.0\powershell.exe'
$configDir = Join-Path $base 'config'
$logs = Join-Path $base 'logs'
$state = Join-Path $base 'state'
$secrets = Join-Path $base 'secrets'
$cache = Join-Path $base 'cache'
$active = Join-Path $configDir 'active.json'
$previous = Join-Path $configDir 'previous.json'
$statusFile = Join-Path $state 'status.json'
$wrapper = Join-Path $app 'CTPRecorder.exe'
$bootstrap = Join-Path $app 'run.ps1'
$serviceSids = @('S-1-5-32-544', 'S-1-5-18')
$pythonVersion = '3.13.18'

function Invoke-Native($Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$(Split-Path -Leaf $Program) failed (exit $LASTEXITCODE)" }
}

function Read-Json($Path) {
    if (Test-Path -LiteralPath $Path) {
        Get-Content -Raw -Encoding UTF8 -LiteralPath $Path | ConvertFrom-Json
    }
}

function Write-Atomic($Path, [byte[]]$Bytes) {
    $temp = "$Path.$PID.tmp"
    try {
        [IO.File]::WriteAllBytes($temp, $Bytes)
        if (Test-Path -LiteralPath $Path) { [IO.File]::Replace($temp, $Path, [NullString]::Value) }
        else { [IO.File]::Move($temp, $Path) }
    } finally {
        if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp }
    }
}

function Write-Utf8($Path, $Text) {
    Write-Atomic $Path ([Text.UTF8Encoding]::new($false).GetBytes($Text))
}

function Set-DirectoryAccess($Path, $Rights) {
    $acl = [Security.AccessControl.DirectorySecurity]::new()
    $acl.SetAccessRuleProtection($true, $false)
    $acl.SetOwner([Security.Principal.SecurityIdentifier]::new($serviceSids[0]))
    foreach ($id in $serviceSids) {
        $sid = [Security.Principal.SecurityIdentifier]::new($id)
        $rule = [Security.AccessControl.FileSystemAccessRule]::new(
            $sid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow')
        $acl.AddAccessRule($rule)
    }
    if ($Rights) {
        $sid = ([Security.Principal.NTAccount]::new($identity)).Translate(
            [Security.Principal.SecurityIdentifier])
        $rule = [Security.AccessControl.FileSystemAccessRule]::new(
            $sid, $Rights, 'ContainerInherit, ObjectInherit', 'None', 'Allow')
        $acl.AddAccessRule($rule)
    }
    Set-Acl -LiteralPath $Path -AclObject $acl
}

function Get-Tool($Name, $Url, $Digest) {
    $output = Join-Path $cache $Name
    if ((Test-Path -LiteralPath $output) -and (Get-FileHash -LiteralPath $output).Hash -eq $Digest) {
        return $output
    }
    $temp = "$output.$PID.download"
    try {
        if ($ToolDirectory) {
            Copy-Item -LiteralPath (Join-Path $ToolDirectory $Name) -Destination $temp
        } else {
            Invoke-WebRequest -UseBasicParsing -TimeoutSec 120 -Uri $Url -OutFile $temp
        }
        if ((Get-FileHash -LiteralPath $temp).Hash -ne $Digest) { throw "Invalid tool hash: $Name" }
        Move-Item -LiteralPath $temp -Destination $output -Force
    } finally {
        if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp }
    }
    $output
}

function Confirm-DataDirectory {
    if ($DataDirectory -notmatch '^[A-Za-z]:\\[^\\]') { throw 'Specify an absolute data directory' }
    $path = [IO.Path]::GetFullPath($DataDirectory)
    if ($path -eq [IO.Path]::GetPathRoot($path)) { throw 'Use a dedicated directory below the volume root' }
    $drive = $path[0]
    $disk = Get-Partition -DriveLetter $drive | Get-Disk
    $volume = Get-Volume -DriveLetter $drive
    if ($disk.IsBoot -or $disk.IsSystem -or $disk.BusType -ne 'NVMe' -or
        $volume.FileSystem -ne 'NTFS' -or $volume.SizeRemaining -lt 100GB) {
        throw 'The data directory must be on a separate NTFS NVMe disk with at least 100 GiB free'
    }
    for ($parent = $path; $parent; $parent = Split-Path -Path $parent -Parent) {
        $item = Get-Item -LiteralPath $parent -Force -ErrorAction SilentlyContinue
        if ($item -and ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'The data path cannot traverse a reparse point'
        }
    }
    $path
}

function Read-EncryptedSettings($Sops, $Source, $Target) {
    $key = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) 'sops\age\keys.txt'
    if (!(Test-Path -LiteralPath $key -PathType Leaf)) { throw 'Existing host age identity is missing' }
    $envelope = Read-Json $Source
    $allowed = @(
        'age12msyf655uft3k9v4y4xsj2kz9we6du0zv98kdk89a7lp8y8jw5kqgw4h9m'
        'age1gn9rdmwjqegcpk4v2r5vll0fyfaf4knzdvuy8krjeqdypn3vcsxspfxnxd'
    )
    $recipients = @($envelope.sops.age | ForEach-Object { $_.recipient })
    if ($envelope.data -notmatch '^ENC\[' -or $recipients.Count -ne 2 -or
        (Compare-Object $allowed $recipients)) { throw 'Unexpected SOPS envelope or recipients' }
    $env:SOPS_AGE_KEY_FILE = $key
    $encoding = [Console]::OutputEncoding
    try {
        [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
        $plaintext = & $Sops decrypt --input-type json --output-type binary $Source 2>$null
        if ($LASTEXITCODE -ne 0) { throw 'The CS34 age identity could not decrypt the SOPS file' }
        try { $connection = ($plaintext -join "`n") | ConvertFrom-Json }
        catch { throw 'Invalid CTP credential document' }
        foreach ($side in @('md_front','td_front')) {
            try { $uri = [uri]$connection.$side } catch { throw "Invalid $side" }
            if ($uri.Scheme -notin @('tcp','ssl') -or !$uri.Host -or $uri.Port -lt 1 -or
                $uri.UserInfo) { throw "Invalid $side" }
            $client = [Net.Sockets.TcpClient]::new()
            try {
                $probe = $client.ConnectAsync($uri.DnsSafeHost, $uri.Port)
                if (!$probe.Wait(5000) -or !$client.Connected) { throw 'Unavailable' }
            } catch { throw "TCP reachability check failed for $side" }
            finally { $client.Dispose() }
        }
        Add-Type -AssemblyName System.Security
        $bytes = [Text.Encoding]::UTF8.GetBytes(($plaintext -join "`n"))
        try {
            Write-Atomic $Target ([Security.Cryptography.ProtectedData]::Protect(
                $bytes, $null, [Security.Cryptography.DataProtectionScope]::LocalMachine))
        } finally { [Array]::Clear($bytes, 0, $bytes.Length) }
    } finally {
        Remove-Item Env:SOPS_AGE_KEY_FILE -ErrorAction SilentlyContinue
        [Console]::OutputEncoding = $encoding
    }
}

function Write-ServiceXml {
    $exe = [Security.SecurityElement]::Escape($ps)
    $script = [Security.SecurityElement]::Escape($bootstrap)
    $work = [Security.SecurityElement]::Escape($app)
    $logPath = [Security.SecurityElement]::Escape($logs)
    Write-Utf8 (Join-Path $app 'CTPRecorder.xml') @"
<service>
  <id>CTPRecorder</id>
  <name>CTP Market Data Recorder</name>
  <description>Headless read-only CTP market data recorder</description>
  <executable>$exe</executable>
  <startarguments>-NoProfile -NonInteractive -ExecutionPolicy Bypass -File &quot;$script&quot;</startarguments>
  <stopexecutable>$exe</stopexecutable>
  <stoparguments>-NoProfile -NonInteractive -ExecutionPolicy Bypass -File &quot;$script&quot; -RequestStop</stoparguments>
  <workingdirectory>$work</workingdirectory>
  <logpath>$logPath</logpath>
  <log mode="roll-by-size"><sizeThreshold>10240</sizeThreshold><keepFiles>5</keepFiles></log>
  <startmode>Automatic</startmode><delayedAutoStart>true</delayedAutoStart>
  <stoptimeout>180 sec</stoptimeout><resetfailure>1 hour</resetfailure>
  <onfailure action="restart" delay="20 sec"/>
  <onfailure action="restart" delay="60 sec"/>
  <onfailure action="restart" delay="120 sec"/>
</service>
"@
}

function Get-RecorderStatus {
    $registered = Get-CimInstance Win32_Service -Filter "Name='$service'"
    [ordered]@{
        service = $registered | Select-Object Name, State, StartMode, StartName, ProcessId
        plan = Read-Json $active
        recorder = Read-Json $statusFile
    }
}

function Start-Recorder {
    $oldStatus = Read-Json $statusFile
    $oldRun = if ($oldStatus) { $oldStatus.run_id }
    Start-Service $service
    for ($i = 0; $i -lt 180; $i++) {
        if ((Get-Service $service).Status -eq 'Running') {
            try { $snap = Read-Json $statusFile } catch { $snap = $null }
            if ($snap -and $snap.run_id -ne $oldRun -and $snap.state -eq 'running') { return }
        }
        Start-Sleep -Seconds 1
    }
    throw 'No fresh recorder heartbeat after start'
}

function Stop-Recorder {
    $instance = Get-Service $service -ErrorAction SilentlyContinue
    if ($instance.Status -eq 'Running') {
        $instance.Stop()
        try {
            $instance.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(20))
        } catch [ServiceProcess.TimeoutException] {
            # Recover a stop initiated by a previously installed wrapper configuration.
            Invoke-Native $ps @('-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',
                (Join-Path $PSScriptRoot 'run.ps1'),'-RequestStop') | Out-Null
            $instance.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(165))
        }
    }
}

function Set-Active($Plan) {
    Write-Utf8 $active ($Plan | ConvertTo-Json -Depth 5)
}

function Install-Release {
    if (!$Revision) { throw 'Specify the Git revision of the transferred source archive' }
    $data = Confirm-DataDirectory
    $oldPlan = Read-Json $active
    if ($oldPlan -and $oldPlan.data -ne $data) { throw 'Deployment data path differs from the active path' }
    foreach ($dir in @($app, $base, $cache, $configDir, $logs, $state, $secrets, $data)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
    Set-DirectoryAccess $cache
    $oldService = Get-CimInstance Win32_Service -Filter "Name='$service'"
    if ($oldService -and ($oldService.StartName -ne $identity -or !$oldService.PathName.Contains($wrapper))) {
        throw 'An existing service with this name has a different binary or identity'
    }
    if (!$oldService) {
        Set-DirectoryAccess $app
        Set-DirectoryAccess $base
        Set-DirectoryAccess $secrets
    }
    $sops = Get-Tool 'sops.exe' 'https://github.com/getsops/sops/releases/download/v3.13.3/sops-v3.13.3.amd64.exe' 'a4a9a398858fe8b2ef72d9686d930bf7c5cece9be74ad83ac3b53cfdd70e6b1c'
    $winsw = Get-Tool 'WinSW-x64.exe' 'https://github.com/winsw/winsw/releases/download/v2.12.0/WinSW-x64.exe' '05b82d46ad331cc16bdc00de5c6332c1ef818df8ceefcd49c726553209b3a0da'
    $uvZip = Get-Tool 'uv.zip' 'https://github.com/astral-sh/uv/releases/download/0.13.13/uv-x86_64-pc-windows-msvc.zip' 'b656d0fee47bfac6d2656743c74131b248aaadcfa7359fa0b0c05b07d8ed576a'
    $release = Join-Path $app "releases\$Revision"
    $source = Join-Path $release 'source'
    $runtime = Join-Path $release 'venv'
    $payload = Join-Path $secrets "$Revision.dpapi"
    $config = Join-Path $configDir "$Revision.toml"
    $repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../..')).Path
    $sopsFile = Join-Path $repo 'secrets\cs34-ctp.json'
    $secretHash = (Get-FileHash -LiteralPath $sopsFile).Hash
    $manifest = Join-Path $release 'ready.json'
    $ready = Read-Json $manifest
    if (!$ready) {
        if ($oldPlan -and $oldPlan.revision -eq $Revision) { throw 'Active release is incomplete' }
        foreach ($dir in @($release, $source, (Join-Path $cache 'uv-tool'))) {
            New-Item -ItemType Directory -Path $dir -Force | Out-Null
        }
        Copy-Item -LiteralPath (Join-Path $repo 'ctp_recorder') -Destination $source -Recurse -Force
        Copy-Item -LiteralPath $PSScriptRoot -Destination $source -Recurse -Force
        Expand-Archive -LiteralPath $uvZip -DestinationPath (Join-Path $cache 'uv-tool') -Force
        $uv = (Get-ChildItem -LiteralPath (Join-Path $cache 'uv-tool') -Recurse -Filter uv.exe |
            Select-Object -First 1).FullName
        $env:UV_PYTHON_INSTALL_DIR = Join-Path $app 'python'
        $env:UV_CACHE_DIR = Join-Path $cache 'uv'
        Invoke-Native $uv @('python','install','--no-bin','--no-registry',$pythonVersion) | Out-Null
        Invoke-Native $uv @('venv','--clear','--python',$pythonVersion,$runtime) | Out-Null
        $python = Join-Path $runtime 'Scripts\python.exe'
        $req = Join-Path $PSScriptRoot '..\windows-requirements.txt'
        # Hardlinks inherit the private cache file's ACL on NTFS. Copy the wheels into the service's venv.
        $pip = @('pip','sync','--require-hashes','--only-binary',':all:','--link-mode','copy',
            '--python',$python,$req)
        if ($WheelDirectory) { $pip += @('--no-index','--find-links',$WheelDirectory) }
        Invoke-Native $uv $pip | Out-Null
        $importDir = Join-Path $state 'vnpy'
        New-Item -ItemType Directory -Path (Join-Path $importDir '.vntrader') -Force | Out-Null
        Push-Location -LiteralPath $importDir
        try {
            $versions = Invoke-Native $python @('-c',
                "import json, platform, importlib.metadata as m; from vnpy_ctp import CtpGateway; print(json.dumps(dict(python=platform.python_version(),vnpy=m.version('vnpy'),vnpy_ctp=m.version('vnpy-ctp'))))")
        } finally { Pop-Location }
        $ready = [ordered]@{ versions=($versions | ConvertFrom-Json); credentialHash=$secretHash }
        Write-Utf8 $manifest ($ready | ConvertTo-Json -Depth 4)
    }
    if ($ready.credentialHash -ne $secretHash) { throw 'The release revision is already associated with another credential' }
    if ($oldPlan -and $oldPlan.revision -eq $Revision) {
        if (!$StageOnly -and (Get-Service $service).Status -ne 'Running') {
            Start-Recorder
            Invoke-Native 'sc.exe' @('config',$service,'start=','delayed-auto') | Out-Null
        }
        return
    }
    $saved = Join-Path $secrets "$Revision.sops.json"
    Read-EncryptedSettings $sops $sopsFile $payload
    Copy-Item -LiteralPath $sopsFile -Destination $saved -Force
    $paths = @("data = '$data'", "state = '$state'", "log = '$logs'")
    if (($data + $state + $logs).Contains("'")) { throw 'TOML paths cannot contain a single quote' }
    Write-Utf8 $config (@('[paths]') + $paths + @('', '[discovery]', 'exchanges = []', 'products = []',
        '', '[storage]', 'warn_free_gib = 100', 'min_free_gib = 20') -join "`n")

    $plan = [ordered]@{ revision=$Revision; data=$data; source=$source; runtime=$runtime;
        config=$config; credential=$payload; sops=$saved; versions=$ready.versions;
        installed_at=[DateTime]::UtcNow.ToString('o') }
    $candidate = Join-Path $cache 'candidate.json'
    Write-Utf8 $candidate ($plan | ConvertTo-Json -Depth 5)
    Invoke-Native $ps @('-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',
        (Join-Path $PSScriptRoot 'run.ps1'),'-Command','validate-config','-PlanPath',$candidate) | Out-Null
    if (!$oldService) {
        Copy-Item -LiteralPath $winsw -Destination $wrapper -Force
        Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'run.ps1') -Destination $bootstrap -Force
        Write-ServiceXml
        Invoke-Native $wrapper @('install') | Out-Null
        Invoke-Native 'sc.exe' @('config',$service,'obj=',$identity,'start=','demand') | Out-Null
    }
    if ((Get-CimInstance Win32_Service -Filter "Name='$service'").StartName -ne $identity) {
        throw 'Unexpected recorder service identity'
    }
    foreach ($dir in @($app, $base, $configDir, $secrets)) { Set-DirectoryAccess $dir 'ReadAndExecute' }
    foreach ($dir in @($logs, $state, $data)) { Set-DirectoryAccess $dir 'Modify' }
    Set-DirectoryAccess $cache
    $wasRunning = (Get-Service $service).Status -eq 'Running'
    Stop-Recorder
    try {
        if ($oldService) {
            Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'run.ps1') -Destination $bootstrap -Force
            Write-ServiceXml
        }
        Set-Active $plan
        if ($StageOnly) {
            Invoke-Native 'sc.exe' @('config',$service,'start=','demand') | Out-Null
        } else {
            Start-Recorder
            Invoke-Native 'sc.exe' @('config',$service,'start=','delayed-auto') | Out-Null
        }
        if ($oldPlan) { Write-Utf8 $previous ($oldPlan | ConvertTo-Json -Depth 5) }
    } catch {
        Stop-Recorder
        if ($oldPlan) {
            Set-Active $oldPlan
            if ($wasRunning) { Start-Recorder }
        }
        throw
    }
}

if ($Action -eq 'status') {
    Get-RecorderStatus | ConvertTo-Json -Depth 10
    return
}
$mutex = [Threading.Mutex]::new($false, 'Global\CTPRecorderDeployment')
try {
    try { $acquired = $mutex.WaitOne(0) } catch [Threading.AbandonedMutexException] { $acquired = $true }
    if (!$acquired) { throw 'Another recorder management operation is in progress' }
    switch ($Action) {
        'deploy' { Install-Release }
        'start' {
            if ((Get-Service $service).Status -ne 'Running') { Start-Recorder }
            Invoke-Native 'sc.exe' @('config',$service,'start=','delayed-auto') | Out-Null
        }
        'stop' { Stop-Recorder }
        'restart' { Stop-Recorder; Start-Recorder }
        'rollback' {
            $current = Read-Json $active
            $prior = Read-Json $previous
            if (!$current -or !$prior) { throw 'No previous release to roll back to' }
            Stop-Recorder
            try {
                Set-Active $prior
                Start-Recorder
                Write-Utf8 $previous ($current | ConvertTo-Json -Depth 5)
            } catch {
                Stop-Recorder
                Set-Active $current
                Start-Recorder
                throw
            }
        }
    }
    Get-RecorderStatus | ConvertTo-Json -Depth 10
} finally {
    if ($acquired) { $mutex.ReleaseMutex() }
    $mutex.Dispose()
}
