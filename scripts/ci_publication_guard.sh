#!/usr/bin/env bash
# Admission check before dependencies, subprocesses or containers. No service changes.
set -euo pipefail
for path in data results test-evidence .kiro docs/implementation/digital_twin_from_recorder_data.md; do
  if [[ -e "$path" || -L "$path" ]]; then echo 'Unexpected non-software path in CI checkout' >&2; exit 1; fi
done
if [[ -n "$(find example-data -type f ! -name '*.md' -print -quit)" ]]; then
  echo 'Unexpected example payload in CI checkout' >&2
  exit 1
fi

# Leave two GiB available plus two GiB of admission headroom for this job.
floor=4096
check_available() {
  local mib="$1"
  if ! [[ "$mib" =~ ^[0-9]+$ ]] || (( mib < floor )); then
    echo 'CI capacity unavailable or below the publication reserve' >&2
    return 1
  fi
  echo "Available memory before job workload (MiB) $mib"
}
check_windows() {
  local pwsh_path
  pwsh_path=$(command -v powershell.exe || true)
  if [[ -z "$pwsh_path" ]]; then pwsh_path=/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe; fi
  local available
  available=$("$pwsh_path" -NoProfile -NonInteractive -Command '[math]::Floor((Get-CimInstance Win32_OperatingSystem -Property FreePhysicalMemory).FreePhysicalMemory / 1024)' | tr -d '\r')
  check_available "$available"
}
case "${RUNNER_OS:?}" in
  Linux)
    check_available "$(awk '/^MemAvailable:/ {print int($2/1024)}' /proc/meminfo)"
    if grep -qi microsoft /proc/sys/kernel/osrelease; then check_windows; fi
    ;;
  Windows) check_windows ;;
  *) exit 1 ;;
esac
printf '%s\n' OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_MAX_THREADS=1 GOMAXPROCS=1 >> "${GITHUB_ENV:?}"
