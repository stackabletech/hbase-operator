#!/usr/bin/env bash
# Usage: omid.sh create-table    (in a master pod)
#        omid.sh basic|si        (in the TSO server's pod)
#        omid.sh committed       (in a master pod)
set -euo pipefail

out=""
# Runs the HBase shell commands on stdin and fails with the output unless all of them succeed.
hbase_shell() {
  if ! out=$(/stackable/hbase/bin/hbase shell --noninteractive 2>&1); then
    echo "$out" | grep -vE '^\s+(\S+ )?at ' | tail -20 >&2
    echo "HBase shell failed" >&2
    exit 1
  fi
}

case $1 in
  create-table)
    # The table the examples write to, with as many versions as Omid's snapshots need.
    hbase_shell <<'SHELL'
create 'MY_TX_TABLE', {NAME => 'MY_CF', VERSIONS => '2147483647', TTL => '2147483647'}
SHELL
    ;;
  basic | si)
    # `basic` writes two rows in one transaction and commits it. `si` commits a value, reads it
    # from a concurrent transaction while another overwrites it, and has a third conflicting
    # transaction rolled back; it throws when a read or the rollback is not what snapshot isolation
    # says. That exception leaves the JVM running on the HBase and TSO clients' threads, so the
    # example is ended after two minutes.
    if timeout 120 /stackable/omid-examples/run.sh "$1"; then
      exit 0
    elif [ $? -eq 124 ]; then
      echo "the $1 example did not exit within 120s; an exception above is why" >&2
    fi
    exit 1
    ;;
  committed)
    # `basic`'s rows in HBase, each with the shadow cell Omid writes once the transaction has
    # committed (`\x00\x80` + qualifier + `\x80`, in UTF-8), whose value is the commit timestamp.
    # One transaction wrote both rows, so both carry the same one.
    hbase_shell <<'SHELL'
get 'MY_TX_TABLE', 'EXAMPLE_ROW1'
get 'MY_TX_TABLE', 'EXAMPLE_ROW2'
SHELL
    for value in val1 val2; do
      if ! grep --quiet -E "^ MY_CF:MY_Q timestamp=.*, value=$value$" <<<"$out"; then
        echo "$out" | tail -20 >&2
        echo "no cell MY_CF:MY_Q with $value" >&2
        exit 1
      fi
    done
    commits=$(sed -n 's/^ MY_CF:\\x00\\xC2\\x80MY_Q\\xC2\\x80 timestamp=.*, value=//p' <<<"$out")
    if [ "$(wc -l <<<"$commits")" -ne 2 ] || [ "$(sort -u <<<"$commits" | wc -l)" -ne 1 ]; then
      echo "$out" | tail -20 >&2
      echo "expected a shadow cell on each row with one commit timestamp, got: $(paste -sd ' ' <<<"$commits")" >&2
      exit 1
    fi
    echo "both rows committed at $(head -1 <<<"$commits")"
    ;;
  *)
    echo "unknown claim $1" >&2
    exit 2
    ;;
esac
