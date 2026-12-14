#!/usr/bin/env bash
# Read the heap flag off the running HBase JVM's command line.
#
# hbase.yaml checks that the operator wrote HBASE_HEAPSIZE into hbase-env.sh. That passes just as
# well when `bin/hbase` never turns it into -Xmx, or when another -Xmx follows it.
#
# Runs on the host: only the read has to happen inside the pod, so there is nothing to copy in.
set -euo pipefail

NAMESPACE="$1"

# pod:expected_heap_mib pairs, passed in by the scenario from `consts.statefulsets`.
TARGETS=("${@:2}")
if [ ${#TARGETS[@]} -eq 0 ]; then
  echo "[FAIL] no targets given, expected pod:heap_mib pairs after the namespace"
  exit 1
fi

for target in "${TARGETS[@]}"; do
  pod="${target%%:*}"
  expected="${target##*:}"

  # One argument per line, from the process whose main class is a master, region server or REST
  # server.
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
