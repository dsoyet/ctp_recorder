[CmdletBinding()]
param(
    [ValidateSet('run','request-stop','validate-config')]
    [string]$Command = 'run',
    [string]$PlanPath
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
try {
    $base = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) 'CTPRecorder'
    if (!$PlanPath) { $PlanPath = Join-Path $base 'config\active.json' }
    $plan = Get-Content -Raw -Encoding UTF8 -LiteralPath $PlanPath | ConvertFrom-Json
    $python = Join-Path $plan.runtime 'Scripts\python.exe'
    $env:PYTHONPATH = $plan.source
    $env:PYTHONDONTWRITEBYTECODE = '1'
    $env:PYTHONUTF8 = '1'
    $arguments = @('-m', 'ctp_recorder.cli', '--config', $plan.config, $Command)
    if ($Command -eq 'request-stop') {
        & $python @arguments
        exit $LASTEXITCODE
    }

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
