[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$RepoRoot,
    [Parameter(Mandatory = $true)]
    [string]$DataDirectory,
    [ValidateRange(1, 30)]
    [int]$PollSeconds = 1,
    [switch]$Once
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$ApprovedRepository = 'Nettking/msh'
$ApprovedBranch = 'main'
$RequestSchema = 'fcp.host-update-request.v1'
$ResultSchema = 'fcp.host-update-result.v1'
$ModelRequestSchema = 'fcp.host-model-install-request.v1'
$ModelResultSchema = 'fcp.host-model-install-result.v1'
$ModelRequestTtlSeconds = 120
$BranchesRequestSchema = 'fcp.host-branches-request.v1'
$BranchesResultSchema = 'fcp.host-branches-result.v1'
$MaxListedBranches = 60
$MaxBytes = 8192
$OidPattern = '^[0-9a-f]{40}$'
$RequestIdPattern = '^[A-Za-z0-9._:-]{1,128}$'
$BranchPattern = '^(?![./-])(?!.*\.\.)(?!.*//)(?!.*@\{)(?!.*\.lock(?:/|$))[A-Za-z0-9][A-Za-z0-9._/-]{0,180}(?<![./])$'
$ModelPattern = '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$'
$UpdateRequiredFreeBytes = 10737418240
$BuildCacheKeepBytes = 8589934592
$DockerResourceHelper = Join-Path $PSScriptRoot 'fcp_docker_resource.ps1'
if (-not (Test-Path -LiteralPath $DockerResourceHelper -PathType Leaf)) {
    throw 'docker_resource_helper_unavailable'
}
. $DockerResourceHelper

function Normalize-DirectoryPath([string]$Value) {
    $full = [System.IO.Path]::GetFullPath($Value)
    $root = [System.IO.Path]::GetPathRoot($full)
    if ($full.Length -le $root.Length) { return $full }
    $separators = [char[]]@(
        [System.IO.Path]::DirectorySeparatorChar,
        [System.IO.Path]::AltDirectorySeparatorChar
    )
    return $full.TrimEnd($separators)
}

$RepoRoot = Normalize-DirectoryPath $RepoRoot
$DataDirectory = Normalize-DirectoryPath $DataDirectory
$env:FCP_DATA_DIR = $DataDirectory
if ([string]::IsNullOrWhiteSpace([string]$env:COMPOSE_PROJECT_NAME)) {
    $env:COMPOSE_PROJECT_NAME = 'fcp'
}
$AgentScriptPath = [System.IO.Path]::GetFullPath($PSCommandPath)
$AgentDirectory = Join-Path $DataDirectory 'federation\update-agent'
$RequestFile = Join-Path $AgentDirectory 'request.json'
$ResultFile = Join-Path $AgentDirectory 'result.json'
New-Item -ItemType Directory -Path $AgentDirectory -Force | Out-Null
$InitialAgentHash = (Get-FileHash -LiteralPath $AgentScriptPath -Algorithm SHA256).Hash

function Get-PathHash([string]$Value) {
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($Value.ToLowerInvariant())
        return ([System.BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-', '').Substring(0, 24)
    }
    finally {
        $sha.Dispose()
    }
}

function Get-RequestResultFile([string]$RequestId) {
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($RequestId)
        $digest = ([System.BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-', '').ToLowerInvariant()
        return Join-Path $AgentDirectory "result-$digest.json"
    }
    finally {
        $sha.Dispose()
    }
}

function Get-ModelResultFile([string]$RequestId) {
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($RequestId)
        $digest = ([System.BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-', '').ToLowerInvariant()
        return Join-Path $AgentDirectory "model-result-$digest.json"
    }
    finally {
        $sha.Dispose()
    }
}

function Last-Text([object[]]$Values) {
    $last = $Values | Select-Object -Last 1
    if ($null -eq $last) { return '' }
    return ([string]$last)
}

function Get-AgentHash {
    return (Get-FileHash -LiteralPath $AgentScriptPath -Algorithm SHA256).Hash
}

function ConvertTo-PowerShellLiteral([string]$Value) {
    return "'" + $Value.Replace("'", "''") + "'"
}

function Start-ReplacementAgent {
    $scriptLiteral = ConvertTo-PowerShellLiteral $AgentScriptPath
    $rootLiteral = ConvertTo-PowerShellLiteral $RepoRoot
    $dataLiteral = ConvertTo-PowerShellLiteral $DataDirectory
    $command = (
        "Start-Sleep -Milliseconds 500; & $scriptLiteral " +
        "-RepoRoot $rootLiteral -DataDirectory $dataLiteral " +
        "-PollSeconds $PollSeconds"
    )
    $bytes = [System.Text.Encoding]::Unicode.GetBytes($command)
    $encoded = [Convert]::ToBase64String($bytes)
    $process = Start-Process `
        -FilePath 'powershell.exe' `
        -ArgumentList @(
            '-NoProfile',
            '-WindowStyle', 'Hidden',
            '-ExecutionPolicy', 'Bypass',
            '-EncodedCommand', $encoded
        ) `
        -WindowStyle Hidden `
        -PassThru
    if ($null -eq $process) {
        throw 'update_agent_reload_failed'
    }
}

$mutexName = 'Global\FCPUpdateAgent-' + (Get-PathHash $RepoRoot)
$createdNew = $false
$mutex = [System.Threading.Mutex]::new($true, $mutexName, [ref]$createdNew)
if (-not $createdNew) {
    exit 0
}
$mutexReleased = $false

function Write-AtomicJsonFile([string]$Path, [string]$Json) {
    $temporary = "$Path.tmp-$PID-$([guid]::NewGuid().ToString('N'))"
    [System.IO.File]::WriteAllText(
        $temporary,
        $Json,
        (New-Object System.Text.UTF8Encoding($false))
    )
    Move-Item -LiteralPath $temporary -Destination $Path -Force
}

function Write-AgentResult {
    param(
        [string]$RequestId,
        [string]$Action,
        [string]$State,
        [AllowNull()][string]$CurrentCommit,
        [AllowNull()][string]$TargetCommit,
        [AllowNull()][string]$RunningCommit,
        [AllowNull()][string]$Code,
        [string]$Message
    )
    $value = [ordered]@{
        schema = $ResultSchema
        request_id = $RequestId
        action = $Action
        state = $State
        current_commit = $CurrentCommit
        target_commit = $TargetCommit
        running_commit = $RunningCommit
        code = $Code
        message = $Message
        completed_at = [DateTimeOffset]::UtcNow.ToString('o')
    }
    $json = $value | ConvertTo-Json -Compress -Depth 5
    if ([System.Text.Encoding]::UTF8.GetByteCount($json) -gt $MaxBytes) {
        throw 'result_too_large'
    }
    Write-AtomicJsonFile (Get-RequestResultFile $RequestId) $json
    Write-AtomicJsonFile $ResultFile $json
}

function Write-ModelResult {
    param(
        [string]$RequestId,
        [string]$Model,
        [string]$Target,
        [bool]$Ok,
        [string]$Code,
        [string]$Message
    )
    $value = [ordered]@{
        schema = $ModelResultSchema
        request_id = $RequestId
        action = 'install'
        model = $Model
        target = $Target
        state = if ($Ok) { 'ready' } else { 'degraded' }
        code = $Code
        message = if ($Message.Length -gt 512) { $Message.Substring(0, 512) } else { $Message }
        completed_at = [DateTimeOffset]::UtcNow.ToString('o')
    }
    $json = $value | ConvertTo-Json -Compress -Depth 5
    Write-AtomicJsonFile (Get-ModelResultFile $RequestId) $json
    Write-AtomicJsonFile (Join-Path $AgentDirectory 'model-result.json') $json
}

function Get-BranchesResultFile([string]$RequestId) {
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($RequestId)
        $digest = ([System.BitConverter]::ToString(
            $sha.ComputeHash($bytes)
        )).Replace('-', '').ToLowerInvariant()
    }
    finally {
        $sha.Dispose()
    }
    return Join-Path $AgentDirectory "branches-result-$digest.json"
}

function Get-ApprovedBranches {
    if (-not (Test-ApprovedRemote (Last-Text (Invoke-Git @('remote', 'get-url', 'origin'))))) {
        throw 'unapproved_remote'
    }
    $listed = Invoke-Git @('ls-remote', '--heads', '--', 'origin')
    $found = [ordered]@{}
    foreach ($line in $listed) {
        $text = ([string]$line).Trim()
        $parts = $text -split "`t", 2
        if ($parts.Count -ne 2) { continue }
        $commit = $parts[0].Trim().ToLowerInvariant()
        if ($commit -notmatch $OidPattern) { continue }
        $reference = $parts[1].Trim()
        if (-not $reference.StartsWith('refs/heads/')) { continue }
        $name = $reference.Substring('refs/heads/'.Length)
        if ($name -notmatch $BranchPattern) { continue }
        $found[$name] = $commit
    }
    $ordered = $found.Keys | Sort-Object -Property @(
        @{ Expression = { $_ -ne $ApprovedBranch } },
        @{ Expression = { $_ } }
    )
    $branches = @()
    foreach ($name in $ordered) {
        if ($branches.Count -ge $MaxListedBranches) { break }
        $branches += [ordered]@{ name = $name; commit = $found[$name] }
    }
    return $branches
}

function Write-BranchesResult {
    param(
        [string]$RequestId,
        [object[]]$Branches,
        [AllowNull()][string]$Code,
        [string]$Message
    )
    $value = [ordered]@{
        schema = $BranchesResultSchema
        request_id = $RequestId
        action = 'branches'
        state = if ($Code) { 'error' } else { 'branches' }
        repository = $ApprovedRepository
        branches = @($Branches)
        code = $Code
        message = $Message
    }
    Write-AtomicJsonFile (Get-BranchesResultFile $RequestId) (
        $value | ConvertTo-Json -Compress -Depth 5
    )
}

function Invoke-BranchesRequest([object]$Request) {
    $requestId = [string]$Request.request_id
    if ($requestId -notmatch $RequestIdPattern) { return $true }
    try {
        Write-BranchesResult $requestId (Get-ApprovedBranches) $null ''
    }
    catch {
        Write-BranchesResult $requestId @() ([string]$_.Exception.Message) (
            'The approved FCP source branch list is unavailable.'
        )
    }
    return $true
}

function Invoke-ExternalResult {
    param([string]$FilePath, [string[]]$Arguments)
    $previousErrorActionPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $output = & $FilePath @Arguments 2>&1
        $exit = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previousErrorActionPreference
    }
    return [pscustomobject]@{
        Output = @($output | ForEach-Object { [string]$_ })
        ExitCode = [int]$exit
    }
}

function Invoke-External {
    param([string]$FilePath, [string[]]$Arguments)
    $result = Invoke-ExternalResult $FilePath $Arguments
    if ($result.ExitCode -ne 0) {
        $rendered = ($result.Output | ForEach-Object { [string]$_ }) -join "`n"
        throw "external_command_failed:${FilePath}:$($result.ExitCode)`n$rendered"
    }
    return @($result.Output)
}

function Invoke-ModelRequest([object]$Request) {
    $requestId = [string]$Request.request_id
    if ($requestId -notmatch $RequestIdPattern) { return $true }
    $model = [string]$Request.model
    $target = [string]$Request.target
    try {
        if ([string]$Request.action -ne 'install') { throw 'malformed_model_action' }
        if ($model -notmatch $ModelPattern) { throw 'invalid_model_identifier' }
        if ($target -notin @('ollama', 'model-provider')) { throw 'invalid_model_target' }
        $created = [DateTimeOffset]::Parse([string]$Request.created_at).ToUniversalTime()
        $expires = [DateTimeOffset]::Parse([string]$Request.expires_at).ToUniversalTime()
        $now = [DateTimeOffset]::UtcNow
        if (
            $created -gt $now.AddMinutes(1) -or
            $expires -le $now -or
            ($expires - $created).TotalSeconds -gt $ModelRequestTtlSeconds
        ) {
            throw 'expired_or_invalid_request'
        }
        $script = Join-Path $RepoRoot 'scripts\windows\fcp_model_pull.ps1'
        $result = Invoke-ExternalResult 'powershell.exe' @(
            '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $script,
            '-RepoRoot', $RepoRoot, '-Model', $model, '-Target', $target
        )
        $ok = $result.ExitCode -eq 0
        $code = if ($ok) {
            'installed'
        } elseif ($result.ExitCode -eq 2) {
            'resource_pressure'
        } else {
            'model_install_failed'
        }
        $message = (Last-Text $result.Output).Trim()
        if ([string]::IsNullOrWhiteSpace($message)) { $message = $code }
        Write-ModelResult $requestId $model $target $ok $code $message
    }
    catch {
        Write-ModelResult $requestId $model $target $false 'model_install_failed' (
            'The host rejected or could not complete the model installation request.'
        )
    }
    return $true
}

function Get-FreeBytes {
    $drive = [System.IO.Path]::GetPathRoot((Resolve-Path $RepoRoot).Path)
    return ([System.IO.DriveInfo]::New($drive)).AvailableFreeSpace
}

function Invoke-BuildCachePrune {
    $result = Invoke-ExternalResult 'docker' @(
        'builder', 'prune', '--force', "--keep-storage=$BuildCacheKeepBytes"
    )
    return ($result.ExitCode -eq 0)
}

function Assert-DiskPreflight {
    $backingPath = Get-FcpDockerBackingPath -RepoRoot $RepoRoot
    if ([string]::IsNullOrWhiteSpace([string]$backingPath)) {
        throw 'docker_backing_resource_unproven'
    }
    $freeBytes = Get-FcpResourceFreeBytes -BackingPath $backingPath
    $level = Get-FcpResourcePressureLevel -FreeBytes $freeBytes
    if ($level -in @('normal', 'warning')) { return }

    Invoke-BuildCachePrune | Out-Null
    $freeBytes = Get-FcpResourceFreeBytes -BackingPath $backingPath
    $level = Get-FcpResourcePressureLevel -FreeBytes $freeBytes
    if ($level -in @('normal', 'warning')) { return }
    throw 'insufficient_disk_for_update'
}

function Invoke-Git([string[]]$Arguments) {
    return Invoke-External 'git' (@('-C', $RepoRoot) + $Arguments)
}

function Test-ApprovedRemote([string]$Value) {
    $normalized = $Value.Trim().TrimEnd('/')
    if ($normalized.EndsWith('.git', [StringComparison]::OrdinalIgnoreCase)) {
        $normalized = $normalized.Substring(0, $normalized.Length - 4)
    }
    if ($normalized -match '^git@github\.com:(?<repo>[^?&#]+)$') {
        return $Matches.repo.Equals(
            $ApprovedRepository,
            [StringComparison]::OrdinalIgnoreCase
        )
    }
    try { $uri = [Uri]$normalized } catch { return $false }
    if ($uri.Scheme -notin @('https', 'ssh') -or $uri.Host -ne 'github.com') {
        return $false
    }
    if ($uri.UserInfo -and $uri.UserInfo -ne 'git') { return $false }
    if ($uri.Query -or $uri.Fragment) { return $false }
    return $uri.AbsolutePath.Trim('/').Equals(
        $ApprovedRepository,
        [StringComparison]::OrdinalIgnoreCase
    )
}

function Get-RunningCommit {
    try {
        $output = Invoke-External 'docker' @(
            'compose', 'exec', '-T', 'flask', 'python', '-c',
            "import os; print(os.environ.get('FCP_BUILD_COMMIT',''))"
        )
        $value = (Last-Text $output).Trim().ToLowerInvariant()
        if ($value -match $OidPattern) { return $value }
    }
    catch { return $null }
    return $null
}

function Get-ServiceRelayVolume([string]$Service) {
    try {
        $ids = Invoke-External 'docker' @('compose', 'ps', '-a', '-q', $Service)
        $containerId = (Last-Text $ids).Trim()
        if ([string]::IsNullOrWhiteSpace($containerId)) { return $null }
        $raw = (Invoke-External 'docker' @('inspect', $containerId)) -join "`n"
        if ([string]::IsNullOrWhiteSpace($raw)) { return $null }
        $decoded = @($raw | ConvertFrom-Json)
        if ($decoded.Count -eq 0) { return $null }
        $mount = @($decoded[0].Mounts) |
            Where-Object {
                [string]$_.Type -eq 'volume' -and
                [string]$_.Destination -eq '/var/lib/fcp-relay'
            } |
            Select-Object -First 1
        if ($null -eq $mount) { return $null }
        $name = [string]$mount.Name
        if ([string]::IsNullOrWhiteSpace($name)) { return $null }
        return $name
    }
    catch { return $null }
}

function Preserve-RelayVolumeSelection {
    $mounted = @()
    foreach ($service in @('flask', 'relay')) {
        $value = Get-ServiceRelayVolume $service
        if (-not [string]::IsNullOrWhiteSpace($value)) { $mounted += $value }
    }
    $mounted = @($mounted | Select-Object -Unique)
    if ($mounted.Count -gt 1) { throw 'relay_state_ambiguous' }
    if ($mounted.Count -eq 1) {
        $env:FCP_RELAY_VOLUME_NAME = [string]$mounted[0]
        return [string]$mounted[0]
    }
    $inherited = [string]$env:FCP_RELAY_VOLUME_NAME
    if (-not [string]::IsNullOrWhiteSpace($inherited)) { return $inherited }
    throw 'relay_state_unresolved'
}

function Test-Ancestor([string]$Older, [string]$Newer) {
    $result = Invoke-ExternalResult 'git' @(
        '-C', $RepoRoot, 'merge-base', '--is-ancestor', $Older, $Newer
    )
    return $result.ExitCode -eq 0
}

# Keep this reader identical in the host engine and standalone migration tool.
function Get-ApprovedMainPin([string]$Root) {
    try {
        if ($env:GIT_DIR -or $env:GIT_COMMON_DIR -or $env:GIT_WORK_TREE) {
            throw 'release_not_approved'
        }
        $directory = [IO.DirectoryInfo]::new((Join-Path $Root '.git'))
        if (-not $directory.Exists -or ($directory.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'release_not_approved'
        }
        $file = [IO.FileInfo]::new((Join-Path $directory.FullName 'msh-approved-main'))
        $forbidden = [IO.FileAttributes]::ReparsePoint -bor [IO.FileAttributes]::Device
        if (-not $file.Exists -or ($file.Attributes -band $forbidden)) {
            throw 'release_not_approved'
        }
        $stream = $file.OpenRead()
        try {
            if ($stream.Length -lt 40 -or $stream.Length -gt 42) { throw 'release_not_approved' }
            $bytes = [byte[]]::new(43)
            $count = $stream.Read($bytes, 0, $bytes.Length)
            if ($count -ne $stream.Length) { throw 'release_not_approved' }
            $value = [Text.Encoding]::ASCII.GetString($bytes, 0, $count)
        }
        finally { $stream.Dispose() }
        if ($value -cnotmatch '\A[0-9a-f]{40}(?:\r?\n)?\z') { throw 'release_not_approved' }
        return $value.Substring(0, 40)
    }
    catch { throw 'release_not_approved' }
}

function Inspect-Checkout([AllowNull()][string]$RequestedTarget) {
    $approval = Get-ApprovedMainPin $RepoRoot
    $top = (Last-Text (Invoke-Git @('rev-parse', '--show-toplevel'))).Trim()
    if ((Normalize-DirectoryPath $top) -ne $RepoRoot) { throw 'unsupported_checkout' }
    $remote = (Last-Text (Invoke-Git @('remote', 'get-url', 'origin'))).Trim()
    if (-not (Test-ApprovedRemote $remote)) { throw 'unapproved_remote' }
    $branch = (Last-Text (
        Invoke-Git @('symbolic-ref', '--quiet', '--short', 'HEAD')
    )).Trim()
    if ($branch -cne $ApprovedBranch) { throw 'detached_head' }
    $current = (Last-Text (
        Invoke-Git @('rev-parse', '--verify', 'HEAD^{commit}')
    )).Trim().ToLowerInvariant()
    if ($current -notmatch $OidPattern) { throw 'unsupported_checkout' }
    $status = Invoke-Git @('status', '--porcelain=v1', '--untracked-files=all')
    if (($status -join '').Length -gt 0) {
        return [ordered]@{
            state='dirty'; current=$current; target=$RequestedTarget;
            code='dirty'; message='Local changes must be reviewed before updating.'
        }
    }
    Invoke-Git @('fetch', '--no-tags', 'origin', 'refs/heads/main') | Out-Null
    $approvedTip = (Last-Text (
        Invoke-Git @('rev-parse', '--verify', 'FETCH_HEAD^{commit}')
    )).Trim().ToLowerInvariant()
    $target = if ($RequestedTarget) { $RequestedTarget.ToLowerInvariant() } else { $approvedTip }
    if ($target -notmatch $OidPattern -or $target -cne $approvedTip) { throw 'target_unavailable' }
    if ($target -cne $approval -or $target -cne (Get-ApprovedMainPin $RepoRoot)) {
        throw 'release_not_approved'
    }
    $targetProbe = Invoke-ExternalResult 'git' @(
        '-C', $RepoRoot, 'cat-file', '-e', "$target^{commit}"
    )
    if ($targetProbe.ExitCode -ne 0 -or -not (Test-Ancestor $target $approvedTip)) {
        throw 'target_unavailable'
    }
    if ($current -eq $target) {
        return [ordered]@{ state='up_to_date'; current=$current; target=$target; code=$null; message=$null }
    }
    if (Test-Ancestor $current $target) {
        return [ordered]@{ state='update_available'; current=$current; target=$target; code=$null; message=$null }
    }
    if (Test-Ancestor $target $current) {
        return [ordered]@{
            state='ahead'; current=$current; target=$target; code='ahead';
            message='This checkout is ahead of approved main.'
        }
    }
    return [ordered]@{
        state='diverged'; current=$current; target=$target; code='diverged';
        message='This checkout has diverged from approved main.'
    }
}

function Wait-RuntimeVerified([string]$Target) {
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds(120)
    while ([DateTimeOffset]::UtcNow -lt $deadline) {
        try {
            $commitOutput = Invoke-External 'docker' @(
                'compose', 'exec', '-T', 'flask', 'python', '-c',
                "import os; print(os.environ.get('FCP_BUILD_COMMIT',''))"
            )
            $running = (Last-Text $commitOutput).Trim().ToLowerInvariant()
            if ($running -eq $Target) {
                Invoke-External 'docker' @(
                    'compose', 'exec', '-T', 'flask', 'python', '-c',
                    "import urllib.request; r=urllib.request.urlopen('http://127.0.0.1:5000/federation', timeout=3); assert 200 <= r.status < 500"
                ) | Out-Null
                $services = Invoke-External 'docker' @(
                    'compose', 'ps', '--status', 'running', '--services'
                )
                $runningServices = @($services | ForEach-Object { $_.Trim() })
                foreach ($required in @('relay', 'recorder', 'flask')) {
                    if ($required -notin $runningServices) {
                        throw "service_not_running:$required"
                    }
                }
                return $running
            }
        }
        catch {}
        Start-Sleep -Seconds 2
    }
    throw 'runtime_verification_timeout'
}

function Ensure-OllamaModel {
    $probe = Invoke-ExternalResult 'docker' @(
        'compose', 'run', '--rm', '--no-deps', '--entrypoint', 'python',
        'flask', '-c',
        "import os; print(os.environ.get('FCP_AI_MODEL') or 'llama3.2:3b')"
    )
    if ($probe.ExitCode -ne 0) { return $false }
    $model = (Last-Text $probe.Output).Trim()
    if ($model -notmatch $ModelPattern) { return $false }
    $script = Join-Path $RepoRoot 'scripts\windows\fcp_model_pull.ps1'
    $result = Invoke-ExternalResult 'powershell.exe' @(
        '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $script,
        '-RepoRoot', $RepoRoot, '-Model', $model, '-Target', 'ollama'
    )
    return ($result.ExitCode -eq 0)
}

function Process-Request {
    if (-not (Test-Path -LiteralPath $RequestFile)) { return $false }
    $processing = Join-Path $AgentDirectory (
        "processing-$([guid]::NewGuid().ToString('N')).json"
    )
    try {
        Move-Item -LiteralPath $RequestFile -Destination $processing -ErrorAction Stop
    }
    catch {
        if (-not (Test-Path -LiteralPath $RequestFile)) { return $false }
        throw
    }

    $requestId = $null
    $action = $null
    $target = $null
    try {
        $info = Get-Item -LiteralPath $processing
        if ($info.Length -gt $MaxBytes) { return $true }
        $raw = [System.IO.File]::ReadAllText($processing)
        try { $request = $raw | ConvertFrom-Json } catch { return $true }

        if ($request.PSObject.Properties.Name -contains 'schema' -and
            [string]$request.schema -eq $BranchesRequestSchema) {
            return Invoke-BranchesRequest $request
        }
        if ($request.PSObject.Properties.Name -contains 'schema' -and
            [string]$request.schema -eq $ModelRequestSchema) {
            return Invoke-ModelRequest $request
        }

        $requestId = [string]$request.request_id
        $action = [string]$request.action
        $target = if ($null -eq $request.target_commit) {
            $null
        } else {
            ([string]$request.target_commit).ToLowerInvariant()
        }
        if ($request.schema -ne $RequestSchema) { throw 'malformed_message' }
        if ($requestId -notmatch $RequestIdPattern) { throw 'malformed_request_id' }
        if ($action -notin @('check', 'apply')) { throw 'malformed_action' }
        if (
            [string]$request.repository -ne $ApprovedRepository -or
            [string]$request.branch -cne $ApprovedBranch
        ) { throw 'unapproved_source' }
        if (
            $action -eq 'apply' -and
            ($null -eq $target -or $target -notmatch $OidPattern)
        ) { throw 'malformed_target' }
        if ($target -and $target -notmatch $OidPattern) { throw 'malformed_target' }
        $created = [DateTimeOffset]::Parse([string]$request.created_at).ToUniversalTime()
        $expires = [DateTimeOffset]::Parse([string]$request.expires_at).ToUniversalTime()
        $now = [DateTimeOffset]::UtcNow
        if (
            $created -gt $now.AddMinutes(1) -or
            $expires -le $now -or
            ($expires - $created).TotalMinutes -gt 15
        ) { throw 'expired_or_invalid_request' }

        if ($action -eq 'apply') {
            $activateProperty = $request.PSObject.Properties['activate_after']
            if ($null -eq $activateProperty) { throw 'malformed_activation_grace' }
            $activateAfter = [DateTimeOffset]::Parse(
                [string]$activateProperty.Value
            ).ToUniversalTime()
            if (
                $activateAfter -lt $created -or
                $activateAfter -gt $expires -or
                ($activateAfter - $created).TotalSeconds -gt 30
            ) { throw 'invalid_activation_grace' }
            $delayMilliseconds = [Math]::Ceiling(
                ($activateAfter - [DateTimeOffset]::UtcNow).TotalMilliseconds
            )
            if ($delayMilliseconds -gt 0) {
                Start-Sleep -Milliseconds ([int][Math]::Min($delayMilliseconds, 30000))
            }
        }

        $inspection = Inspect-Checkout $target
        $runningBefore = Get-RunningCommit
        if ($action -eq 'check') {
            $message = if ($null -eq $inspection.message) { '' } else { [string]$inspection.message }
            Write-AgentResult `
                -RequestId $requestId `
                -Action $action `
                -State $inspection.state `
                -CurrentCommit $inspection.current `
                -TargetCommit $inspection.target `
                -RunningCommit $runningBefore `
                -Code $inspection.code `
                -Message $message
            return $true
        }
        if ($inspection.state -notin @('update_available', 'up_to_date')) {
            $message = if ($null -eq $inspection.message) {
                'The checkout is not eligible for activation.'
            } else { [string]$inspection.message }
            Write-AgentResult `
                -RequestId $requestId `
                -Action $action `
                -State $inspection.state `
                -CurrentCommit $inspection.current `
                -TargetCommit $inspection.target `
                -RunningCommit $runningBefore `
                -Code $inspection.code `
                -Message $message
            return $true
        }
        # Even an already-current checkout can replace running services.
        if ((Get-ApprovedMainPin $RepoRoot) -cne $target) { throw 'release_not_approved' }
        if ($inspection.state -eq 'update_available') {
            Invoke-Git @('merge', '--ff-only', $target) | Out-Null
        }
        $proven = (Last-Text (
            Invoke-Git @('rev-parse', '--verify', 'HEAD^{commit}')
        )).Trim().ToLowerInvariant()
        if ($proven -ne $target) { throw 'source_verification_failed' }
        $buildStatus = Invoke-Git @('status', '--porcelain=v1', '--untracked-files=all')
        if (($buildStatus -join '').Length -gt 0) { throw 'dirty_build_context' }

        Preserve-RelayVolumeSelection | Out-Null
        if ((Get-ApprovedMainPin $RepoRoot) -cne $target) { throw 'release_not_approved' }
        $env:FCP_BUILD_COMMIT = $target
        Assert-DiskPreflight
        Invoke-External 'docker' @(
            'compose', 'build', 'relay', 'flask', 'recorder'
        ) | Out-Null
        Invoke-BuildCachePrune | Out-Null
        if ((Get-ApprovedMainPin $RepoRoot) -cne $target) { throw 'release_not_approved' }
        Invoke-External 'docker' @(
            'compose', 'up', '-d', 'relay', 'recorder'
        ) | Out-Null
        $ollamaStart = Invoke-ExternalResult 'docker' @(
            'compose', 'up', '-d', 'ollama'
        )
        $aiReady = $false
        if ($ollamaStart.ExitCode -eq 0) {
            $aiReady = [bool](Ensure-OllamaModel)
        }
        Invoke-External 'docker' @('compose', 'stop', 'flask') | Out-Null
        $resume = Invoke-ExternalResult 'docker' @(
            'compose', 'run', '--rm', '--no-deps', '--entrypoint', 'python',
            'flask', '-m', 'catalog.flask_app.services.existing_setup_resume'
        )
        if ($resume.ExitCode -notin @(0, 4)) {
            throw "resume_failed:$($resume.ExitCode)"
        }
        Invoke-External 'docker' @('compose', 'up', '-d', 'flask') | Out-Null
        $running = Wait-RuntimeVerified $target
        $message = if ($aiReady) {
            'FCP source, core images, services, running commit, and optional AI model were updated and verified.'
        } else {
            'FCP source, core images, services, and running commit were updated and verified; AI remains optional and unavailable or resource-paused.'
        }
        Write-AgentResult `
            -RequestId $requestId `
            -Action $action `
            -State 'runtime_verified' `
            -CurrentCommit $target `
            -TargetCommit $target `
            -RunningCommit $running `
            -Code 'updated' `
            -Message $message
        return $true
    }
    catch {
        $safeRequestId = if (
            $requestId -and $requestId -match $RequestIdPattern
        ) { $requestId } else { 'invalid-request' }
        $safeAction = if ($action -in @('check', 'apply')) { $action } else { 'unknown' }
        $current = $null
        $running = $null
        $failureCode = $_.Exception.Message
        if ($failureCode -notin @('release_not_approved', 'target_unavailable')) {
            $failureCode = 'host_update_failed'
            try {
                $current = (Last-Text (
                    Invoke-Git @('rev-parse', '--verify', 'HEAD^{commit}')
                )).Trim().ToLowerInvariant()
            }
            catch {}
            $running = Get-RunningCommit
        }
        Write-AgentResult `
            -RequestId $safeRequestId `
            -Action $safeAction `
            -State 'error' `
            -CurrentCommit $current `
            -TargetCommit $target `
            -RunningCommit $running `
            -Code $failureCode `
            -Message 'The host update agent stopped safely before it could verify the requested runtime.'
        Write-Warning "FCP update request failed: $($_.Exception.Message)"
        return $true
    }
    finally {
        Remove-Item -LiteralPath $processing -Force -ErrorAction SilentlyContinue
    }
}

try {
    Set-Location -LiteralPath $RepoRoot
    while ($true) {
        $processed = Process-Request
        if ($Once) { break }
        if ($processed -and (Get-AgentHash) -ne $InitialAgentHash) {
            Start-ReplacementAgent
            $mutex.ReleaseMutex() | Out-Null
            $mutexReleased = $true
            $mutex.Dispose()
            exit 0
        }
        if (-not $processed) { Start-Sleep -Seconds $PollSeconds }
    }
}
finally {
    if (-not $mutexReleased) {
        $mutex.ReleaseMutex() | Out-Null
        $mutex.Dispose()
    }
}
