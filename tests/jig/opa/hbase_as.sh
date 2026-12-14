#!/usr/bin/env bash
# Usage: hbase_as.sh <user> <claim>
#
# Runs HBase shell commands as `<user>/access-hbase.<namespace>.svc.cluster.local`, one of admin,
# developer, public and readonlyuser, and checks one claim about what the policy in
# opa-cluster.yaml lets that user do. The shell runs with `--noninteractive`, so it stops at the
# first command that fails and exits non-zero: an allowed claim passes only when every command
# succeeded. A refused claim runs the shell as it is, and the step's `rejected:` says what the
# refusal has to show.
#
# The shell's `exists` asks whether a table exists, so a row's existence, which is what reaches the
# authorizer's preExists, is asked through the Java client the shell runs on.
set -euo pipefail

user=$1
claim=$2

namespace=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)

# The HDFS discovery files spell the realm `${env.KERBEROS_REALM}`, which config-utils does not
# resolve, so it is substituted here. config-utils reads it from the environment
# for hbase-site.xml's `${env:KERBEROS_REALM}`.
KERBEROS_REALM=$(grep -oP 'default_realm = \K.*' /stackable/kerberos/krb5.conf)
export KERBEROS_REALM
sed -e "s/\${env.KERBEROS_REALM}/$KERBEROS_REALM/g" /stackable/conf/hdfs_mount/core-site.xml > /stackable/conf/hbase/core-site.xml
sed -e "s/\${env.KERBEROS_REALM}/$KERBEROS_REALM/g" /stackable/conf/hdfs_mount/hdfs-site.xml > /stackable/conf/hbase/hdfs-site.xml
cp /stackable/conf/hbase_mount/hbase-site.xml /stackable/conf/hbase/hbase-site.xml
config-utils template /stackable/conf/hbase/hbase-site.xml > /dev/null

export KRB5CCNAME=/tmp/krb5cc_$user
kinit -kt /stackable/kerberos/keytab "$user/access-hbase.$namespace.svc.cluster.local"

out=""
# Runs the commands on stdin and fails with the output unless all of them succeed.
allowed() {
  if ! out=$(/stackable/hbase/bin/hbase shell --noninteractive 2>&1); then
    echo "$out" | grep -vE '^\s+(\S+ )?at ' | tail -20 >&2
    echo "$user: refused or failed, expected every command to succeed" >&2
    exit 1
  fi
}

# Runs the commands on stdin, for a claim the authorizer has to refuse.
refused() {
  /stackable/hbase/bin/hbase shell --noninteractive
}

# Fails unless the last output holds a line matching the pattern.
expect() {
  if ! grep --quiet --extended-regexp -- "$1" <<<"$out"; then
    echo "$out" | tail -20 >&2
    echo "$user: $2: no line matching '$1'" >&2
    exit 1
  fi
}

case $claim in
  create-namespaces)
    allowed <<'EOF'
create_namespace 'developers'
create_namespace 'public'
EOF
    ;;
  own-table)
    # developer in `developers`, public in `public`.
    ns=${user/developer/developers}
    allowed <<EOF
create '$ns:test', 'cf1'
put '$ns:test', 'row1', 'cf1', 41
put '$ns:test', 'row2', 'cf1', 42
put '$ns:test', 'row3', 'cf1', 43
scan '$ns:test'
count '$ns:test'
EOF
    expect '^3 row\(s\)' "count of $ns:test"
    ;;
  read-all)
    for ns in developers public; do
      allowed <<EOF
count '$ns:test'
EOF
      expect '^3 row\(s\)' "count of $ns:test"
    done
    ;;
  get-delete-append)
    allowed <<'EOF'
get 'developers:test', 'row1'
delete 'developers:test', 'row1', 'cf1'
append 'developers:test', 'row2', 'cf1', 'extra'
get 'developers:test', 'row2'
EOF
    expect 'value=41' "row1 before its delete"
    expect 'value=42extra' "row2 after the append"
    ;;
  exists-incr-describe)
    allowed <<'EOF'
puts get_table('developers:test').table.exists(org.apache.hadoop.hbase.client.Get.new('row2'.to_java_bytes))
incr 'developers:test', 'counter_row', 'cf1:counter', 5
describe 'developers:test'
describe_namespace 'developers'
EOF
    expect '^true$' "exists on row2"
    expect 'COUNTER VALUE = 5' "incr of counter_row"
    ;;
  list-own)
    allowed <<'EOF'
list
EOF
    expect '^developers:test$' "list"
    if grep --quiet '^public:test$' <<<"$out"; then
      echo "$out" | tail -20 >&2
      echo "$user: list shows public:test, which the policy does not grant" >&2
      exit 1
    fi
    ;;
  table-ddl-snapshots)
    allowed <<'EOF'
create 'developers:admin_table', 'cf1'
disable 'developers:admin_table'
drop 'developers:admin_table'
snapshot 'developers:test', 'test_snap'
clone_snapshot 'test_snap', 'developers:cloned_table'
disable 'developers:cloned_table'
drop 'developers:cloned_table'
list_snapshots
disable 'developers:test'
restore_snapshot 'test_snap'
enable 'developers:test'
delete_snapshot 'test_snap'
EOF
    ;;
  namespace-and-cluster-admin)
    allowed <<'EOF'
create_namespace 'temp_ns'
alter_namespace 'temp_ns', {METHOD => 'set', 'PROPERTY_NAME' => 'PROPERTY_VALUE'}
drop_namespace 'temp_ns'
create 'developers:mgmt_table', 'cf1'
flush 'developers:mgmt_table'
alter 'developers:mgmt_table', {NAME => 'cf1', COMPRESSION => 'NONE'}
create 'developers:truncate_me', 'cf1'
truncate 'developers:truncate_me'
disable 'developers:truncate_me'
drop 'developers:truncate_me'
disable 'developers:mgmt_table'
drop 'developers:mgmt_table'
balancer
balance_switch false
balance_switch true
list_procedures
list_locks
EOF
    ;;
  get-exists)
    allowed <<'EOF'
get 'developers:test', 'row2'
puts get_table('developers:test').table.exists(org.apache.hadoop.hbase.client.Get.new('row2'.to_java_bytes))
EOF
    expect 'value=42extra' "row2"
    expect '^true$' "exists on row2"
    ;;
  # Refused for one user and allowed for another, who is the step's control. What they write is
  # named after the user, so the control's write is not the one refused-writes-absent looks for.
  put-public)
    refused <<EOF
put 'public:test', 'row_$user', 'cf1', 'unauthorized'
EOF
    ;;
  put)
    refused <<EOF
put 'developers:test', 'row_$user', 'cf1', 'unauthorized'
EOF
    ;;
  describe-public)
    refused <<'EOF'
describe_namespace 'public'
EOF
    ;;
  create-public)
    refused <<EOF
create 'public:${user}_table', 'cf1'
EOF
    ;;
  refused-writes-absent)
    # The refused writes left nothing behind.
    allowed <<'EOF'
get 'public:test', 'row_developer'
get 'developers:test', 'row_readonlyuser'
exists 'public:developer_table'
EOF
    if [ "$(grep -cE '^0 row\(s\)' <<<"$out")" -ne 2 ]; then
      echo "$out" | tail -20 >&2
      echo "$user: a refused put wrote a row" >&2
      exit 1
    fi
    expect 'Table public:developer_table does not exist' "the refused create"
    ;;
  *)
    echo "unknown claim $claim" >&2
    exit 2
    ;;
esac
echo "$user: $claim"
