#!/usr/bin/env bash
# Usage: check_heap.sh <namespace> <pod>:<heap_mib>...
#
# Requires each pod's running HBase JVM to have -Xmx<heap_mib>m last on its command line. hbase.yaml
# only sees HBASE_HEAPSIZE in hbase-env.sh, which passes when `bin/hbase` drops it or another -Xmx
# follows.
set -euo pipefail

NAMESPACE="$1"

TARGETS=("${@:2}")
if [ ${#TARGETS[@]} -eq 0 ]; then
  echo "[FAIL] no targets given, expected pod:heap_mib pairs after the namespace"
  exit 1
fi

for target in "${TARGETS[@]}"; do
  pod="${target%%:*}"
  expected="${target##*:}"

  # The arguments, one per line, of the HBase master, region server or REST server process.
  # shellcheck disable=SC2016 # expanded by the shell in the container
  if ! args=$(kubectl exec -n "$NAMESPACE" "$pod" -c hbase -- sh -c '
    for cmdline in /proc/[0-9]*/cmdline; do
      if tr "\0" "\n" < "$cmdline" | grep -qxE "org\.apache\.hadoop\.hbase\.(master\.HMaster|regionserver\.HRegionServer|rest\.RESTServer)"; then
        tr "\0" "\n" < "$cmdline"
      fi
    done'); then
    echo "[FAIL] $pod: could not read its processes (kubectl exec failed)"
    exit 1
  fi
  if [ -z "$args" ]; then
    echo "[FAIL] $pod: no process runs an HBase master, region server or REST server"
    exit 1
  fi

  # The JVM takes the last -Xmx it is given, so an earlier one is no evidence.
  actual=$(grep -- '^-Xmx' <<< "$args" | tail -n 1 || true)
  if [ "$actual" != "-Xmx${expected}m" ]; then
    echo "[FAIL] $pod: the JVM runs with ${actual:-no -Xmx}, expected -Xmx${expected}m"
    exit 1
  fi

  echo "[OK] $pod: the JVM runs with -Xmx${expected}m"
done
