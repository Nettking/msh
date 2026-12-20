# Invoked by test_host_main_approval.py with a temporary PATH and checkout.
param([string]$Sandbox, [string]$Scenario)
$ErrorActionPreference = 'Stop'
[Diagnostics.Process]::GetCurrentProcess().PriorityClass = 'BelowNormal'
$hostScripts = Split-Path -Parent $PSScriptRoot
$checkout = Join-Path $Sandbox 'checkout'
$data = Join-Path $Sandbox 'state'
$gitDirectory = Join-Path $checkout '.git'
[IO.Directory]::CreateDirectory($gitDirectory) | Out-Null
$pin = Join-Path $gitDirectory 'msh-approved-main'
$script:tip = 'b' * 40
$script:old = 'a' * 40
$script:headCommit = $script:old
$script:events = [Collections.Generic.List[string]]::new()
$script:revoke = $false
$env:MSH_APPROVED_MAIN = $script:tip

if ($Scenario -eq 'cleanup') {
    . (Join-Path $hostScripts 'fcp_update_agent_runner.ps1') -RepoRoot $checkout -DataDirectory $data -Once
    function docker {
        $script:events.Add('prune')
        $global:LASTEXITCODE = 0
    }
    $marker = Join-Path $Sandbox 'built.txt'
    Invoke-PostBuildCachePrune $marker $script:tip | Out-Null
    [IO.File]::WriteAllText($marker, $script:old)
    Invoke-PostBuildCachePrune $marker $script:tip | Out-Null
    if ($script:events.Count) { throw 'unexpected-prune' }
    [IO.File]::WriteAllText($marker, $script:tip + [Environment]::NewLine)
    Invoke-PostBuildCachePrune $marker $script:tip | Out-Null
    if ($script:events.Count -ne 1) { throw 'missing-prune' }
    Write-Output 'fixture-passed'
    exit 0
}

# Load the real engine with an empty inbox. Replace only external operations.
. (Join-Path $hostScripts 'fcp_update_engine.ps1') -RepoRoot $checkout -DataDirectory $data -Once
function Invoke-ExternalResult([string]$FilePath, [string[]]$Arguments) {
    $output = @()
    if ($FilePath -eq 'git') {
        switch ($Arguments[2]) {
            'rev-parse' {
                $output = switch ($Arguments[-1]) {
                    '--show-toplevel' { $checkout }
                    'HEAD^{commit}' { $script:headCommit }
                    'FETCH_HEAD^{commit}' { $script:tip }
                    default { throw 'unexpected-revision' }
                }
            }
            'remote' { $output = 'https://github.com/Nettking/msh.git' }
            'symbolic-ref' { $output = 'main' }
            'status' {}
            'fetch' { $script:events.Add('fetch:' + $Arguments[-1]) }
            'cat-file' {}
            'merge-base' {}
            'merge' {
                $script:events.Add('merge')
                $script:headCommit = $Arguments[-1]
            }
            default { throw 'unexpected-command' }
        }
    } elseif ($FilePath -eq 'docker') {
        $script:events.Add('docker:' + $Arguments[1])
    } else { throw 'unexpected-executable' }
    return [pscustomobject]@{ Output = @($output); ExitCode = 0 }
}
function Get-RunningCommit {
    if ($script:revoke) { [IO.File]::WriteAllText($pin, $script:old) }
    return $script:headCommit
}
function Preserve-RelayVolumeSelection { $script:events.Add('volume') }
function Assert-DiskPreflight { $script:events.Add('preflight') }
function Ensure-OllamaModel { return $false }
function Wait-RuntimeVerified { return $script:headCommit }

function Test-Request([string]$Action, $Commit, [string]$Expected, [string]$Code = '') {
    $script:events.Clear()
    $now = [DateTimeOffset]::UtcNow
    $request = @{
        schema = 'fcp.host-update-request.v1'
        repository = 'Nettking/msh'
        branch = 'main'
        action = $Action
        target_commit = $Commit
        request_id = 'example'
        created_at = $now.ToString('o')
        activate_after = $now.ToString('o')
        expires_at = $now.AddMinutes(1).ToString('o')
    }
    [IO.File]::WriteAllText($RequestFile, ($request | ConvertTo-Json -Compress))
    if (-not (Process-Request)) { throw 'unprocessed-request' }
    $response = [IO.File]::ReadAllText($ResultFile) | ConvertFrom-Json
    if ($response.state -ne $Expected) { throw "wrong-state:$($response.state)" }
    if ($Code -and $response.code -ne $Code) { throw "wrong-code:$($response.code)" }
    if ($Expected -ne 'runtime_verified' -and @($script:events | Where-Object { $_ -notlike 'fetch:*' }).Count) {
        throw 'unauthorized-mutation'
    }
}

switch ($Scenario) {
    'approval' {
        $script:headCommit = $script:tip
        Test-Request check $null error release_not_approved
        foreach ($value in @('', $script:old, $script:tip.ToUpperInvariant(),
                ($script:tip + "`r"), ($script:tip + "`n`n"), (' ' + $script:tip), ($script:tip + [char]0))) {
            [IO.File]::WriteAllText($pin, $value)
            Test-Request apply $script:tip error release_not_approved
        }
        [IO.File]::WriteAllText($pin, $script:old)
        Test-Request apply $script:old error target_unavailable
        [IO.Directory]::Move($gitDirectory, (Join-Path $checkout 'metadata'))
        [IO.File]::WriteAllText($gitDirectory, 'gitdir: metadata')
        Test-Request apply $script:tip error release_not_approved
    }
    'mutation' {
        $script:revoke = $true
        foreach ($head in @($script:old, $script:tip)) {
            $script:headCommit = $head
            [IO.File]::WriteAllText($pin, $script:tip)
            Test-Request apply $script:tip error release_not_approved
        }
    }
    'positive' {
        [IO.File]::WriteAllText($pin, $script:tip)
        Test-Request check $null update_available
        if (-not $script:events.Contains('fetch:refs/heads/main')) { throw 'wrong-branch' }
        [IO.File]::WriteAllText($pin, $script:tip + "`n")
        Test-Request apply $script:tip runtime_verified
        if (-not $script:events.Contains('merge')) { throw 'missing-fast-forward' }
        [IO.File]::WriteAllText($pin, $script:tip + "`r`n")
        Test-Request apply $script:tip runtime_verified
        if ($script:events.Contains('merge') -or -not $script:events.Contains('docker:build')) {
            throw 'incorrect-current-activation'
        }
    }
    default { throw 'unknown-scenario' }
}
Write-Output 'fixture-passed'
