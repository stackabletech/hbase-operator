#!/usr/bin/env bash
# Usage: snapshot.sh create|export|delete|import|restore
#
# The steps of a snapshot's round trip through S3, one per call:
#   create    table `test` with row r1 = 42, snapshot `snap` of it, and the table dropped
#   export    `snap` copied to s3a://hbase/snap
#   delete    `snap` deleted from HBase, so only the copy in S3 is left
#   import    `snap` copied from S3 back into HBase's root directory; the export tool refuses a
#             copy missing an HFile
#   restore   `snap` restored, and r1 reads back as 42
#
# Runs in snapshot-client.
set -euo pipefail

# The key Garage creates with the bucket, from garage.yaml.
export AWS_ACCESS_KEY_ID=GK31c0ffee31c0ffee31c0ffee
# Read by the AWS SDK 1.x of Hadoop 3.3
export AWS_SECRET_KEY=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef
# Read by the AWS SDK 2.x of Hadoop 3.4
export AWS_SECRET_ACCESS_KEY=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef
export AWS_ENDPOINT=http://garage:3900/
export AWS_SSL_ENABLED=false
export AWS_PATH_STYLE_ACCESS=true

# Garage rejects a request signed for any region but its `s3_region`, and the image's wrapper sets
# none. A generic option, so it has to come before the export's own arguments.
region=-Dfs.s3a.endpoint.region=region-1

# `export-snapshot-to-s3` links its jars into `libjars` here.
cd /stackable/test

shell() {
  /stackable/hbase/bin/hbase shell --noninteractive 2>&1
}

# Fails unless the output holds the line, and shows the output when it does not. Every command's
# output is kept whatever its exit code, so a failure shows why.
expect() {
  local output=$1 pattern=$2 what=$3
  if ! grep --quiet --extended-regexp -- "$pattern" <<<"$output"; then
    grep -v "^\s*at " <<<"$output" | tail -30 >&2
    echo "$what: no line matching '$pattern'" >&2
    exit 1
  fi
}

case $1 in
  create)
    out=$(shell <<'EOF'
create 'test', 'cf1'
put 'test', 'r1', 'cf1', 42
snapshot 'test', 'snap'
disable 'test'
drop 'test'
list_snapshots
EOF
) || true
    expect "$out" '=> \["snap"\]' "list_snapshots after the table was dropped"
    ;;
  export)
    # --no-checksum-verify until HBASE-28998: the checksum from HBASE-28625 breaks copies to S3.
    out=$(export-snapshot-to-s3 "$region" --no-checksum-verify --snapshot snap \
      --copy-to s3a://hbase/snap --overwrite 2>&1 || true)
    expect "$out" 'Export Completed: snap' "export to S3"
    ;;
  delete)
    out=$(shell <<'EOF'
delete_snapshot 'snap'
list_snapshots
EOF
) || true
    expect "$out" '=> \[\]' "list_snapshots after deleting snap"
    ;;
  import)
    out=$(export-snapshot-to-s3 "$region" --no-checksum-verify --snapshot snap \
      --copy-from s3a://hbase/snap --copy-to hdfs://test-hdfs/hbase --overwrite 2>&1 || true)
    expect "$out" 'Export Completed: snap' "import from S3"
    ;;
  restore)
    out=$(shell <<'EOF'
restore_snapshot 'snap'
get 'test', 'r1'
EOF
) || true
    expect "$out" 'cf1:.*value=42' "row r1 of the restored table"
    ;;
  *)
    echo "unknown command $1" >&2
    exit 2
    ;;
esac
echo "$1: done"
