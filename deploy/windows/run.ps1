[CmdletBinding()]
param(
    [ValidateSet('run','validate-config')]
    [string]$Command = 'run',
    [string]$PlanPath,
    [switch]$RequestStop
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
try {
    $base = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) 'CTPRecorder'
    if ($RequestStop) {
        $state = Join-Path $base 'state'
        $heartbeat = Join-Path $state 'status.json'
        if (Test-Path -LiteralPath $heartbeat) {
            $status = Get-Content -Raw -Encoding UTF8 -LiteralPath $heartbeat | ConvertFrom-Json
            if ($status.state -in @('starting','running')) {
                $path = Join-Path $state 'stop-request.json'
                $temp = "$path.$PID.tmp"
                try {
                    $request = @{run_id=$status.run_id} | ConvertTo-Json -Compress
                    [IO.File]::WriteAllText($temp, $request, [Text.UTF8Encoding]::new($false))
                    if (Test-Path -LiteralPath $path) {
                        [IO.File]::Replace($temp, $path, [NullString]::Value)
                    } else { [IO.File]::Move($temp, $path) }
                } finally {
                    if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp }
                }
            }
        }
        exit 0
    }
    if (!$PlanPath) { $PlanPath = Join-Path $base 'config\active.json' }
    $plan = Get-Content -Raw -Encoding UTF8 -LiteralPath $PlanPath | ConvertFrom-Json
    $python = Join-Path $plan.runtime 'Scripts\python.exe'
    $env:PYTHONPATH = $plan.source
    $env:PYTHONDONTWRITEBYTECODE = '1'
    $env:PYTHONUTF8 = '1'
    $arguments = @('-m', 'ctp_recorder.cli', '--config', $plan.config, $Command)
    Add-Type -AssemblyName System.Security
    $secret = [Security.Cryptography.ProtectedData]::Unprotect(
        [IO.File]::ReadAllBytes($plan.credential), $null,
        [Security.Cryptography.DataProtectionScope]::LocalMachine
    )
    try {
        $OutputEncoding = [Text.UTF8Encoding]::new($false)
        $arguments += '--connection-stdin'
        if ($Command -eq 'validate-config') { $arguments += '--check-credentials' }
        [Text.Encoding]::UTF8.GetString($secret) | & $python @arguments
        $result = $LASTEXITCODE
    } finally {
        [Array]::Clear($secret, 0, $secret.Length)
    }
    exit $result
} catch {
    [Console]::Error.WriteLine('CTPRecorder bootstrap failed: ' + $_.Exception.GetType().Name)
    exit 1
}
