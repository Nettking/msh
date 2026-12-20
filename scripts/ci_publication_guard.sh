#!/usr/bin/env bash
# Admission check before dependencies, subprocesses or containers. No service changes.
set -euo pipefail
# A reused worktree can retain empty directories created by synthetic tests.
# Refuse any payload, special file or symlink. Never open or print its contents.
for path in data results test-evidence .kiro; do
  if [[ -L "$path" || ( -e "$path" && ! -d "$path" ) ]]; then
    echo 'Unexpected non-directory in excluded CI locations' >&2
    exit 1
  fi
  if [[ -d "$path" ]]; then
    entry=$(find "$path" ! -type d -print -quit)
    if [[ -n "$entry" ]]; then echo 'Excluded CI directory contains entries' >&2; exit 1; fi
  fi
done
note=docs/implementation/digital_twin_from_recorder_data.md
if [[ -e "$note" || -L "$note" ]]; then echo 'Excluded note in CI checkout' >&2; exit 1; fi
if [[ ! -d example-data || -L example-data ]]; then exit 1; fi
entry=$(find example-data ! -type d ! \( -type f -name '*.md' \) -print -quit)
if [[ -n "$entry" ]]; then echo 'Unexpected example payload in CI checkout' >&2; exit 1; fi

# Require the 2 GiB reserve on each OS. Physical hosts need 2 GiB extra.
# A WSL guest shares host RAM and can have a smaller VM ceiling. Require
# 768 MiB of additional guest headroom AND the full Windows host check.
reserve=2048
host_minimum=$((reserve + 2048))
guest_minimum=$((reserve + 768))
check_available() {
  local mib="$1" floor="${3:-$host_minimum}"
  if ! [[ "$mib" =~ ^[0-9]+$ ]]; then
    echo "Cannot read available memory for ${2:-runner}" >&2
    return 1
  fi
  echo "Available memory for ${2:-runner} (MiB) $mib, admission minimum $floor"
  if (( mib < floor )); then
    echo 'CI capacity below the publication reserve' >&2
    return 1
  fi
}
check_windows() {
  local pwsh_path
  pwsh_path=$(command -v powershell.exe || true)
  if [[ -z "$pwsh_path" ]]; then pwsh_path=/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe; fi
  local available
  available=$("$pwsh_path" -NoProfile -NonInteractive -Command '[math]::Floor((Get-CimInstance Win32_OperatingSystem -Property FreePhysicalMemory).FreePhysicalMemory / 1024)' | tr -d '\r') || { echo 'Windows memory probe failed' >&2; return 1; }
  check_available "$available" Windows
}
case "${RUNNER_OS:?}" in
  Linux)
    awk '/^MemTotal:/ {print "Linux capacity (MiB)", int($2/1024)}' /proc/meminfo
    # WSL has a separate guest limit. Check both budgets before admission.
    refused=0
    available=$(awk '/^MemAvailable:/ {print int($2/1024)}' /proc/meminfo)
    if grep -qi microsoft /proc/sys/kernel/osrelease; then
      check_available "$available" Linux "$guest_minimum" || refused=1
      check_windows || refused=1
    else
      check_available "$available" Linux || refused=1
    fi
    if (( refused )); then exit 1; fi
    ;;
  Windows) check_windows ;;
  *) exit 1 ;;
esac
printf '%s\n' OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_MAX_THREADS=1 GOMAXPROCS=1 >> "${GITHUB_ENV:?}"
