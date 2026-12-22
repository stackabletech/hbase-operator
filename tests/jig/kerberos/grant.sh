#!/usr/bin/env bash
# Grants testuser CREATE as HBase's own principal, in a master pod, and reads the grant back.
set -euo pipefail

namespace=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)
export KRB5CCNAME=/tmp/krb5cc_grant
kinit -kt /stackable/kerberos/keytab "hbase/test-hbase.$namespace.svc.cluster.local"

if ! out=$(/stackable/hbase/bin/hbase shell --noninteractive 2>&1 <<'SHELL'
grant 'testuser', 'C'
user_permission
SHELL
); then
  echo "$out" | grep -vE '^\s+(\S+ )?at ' | tail -20 >&2
  echo "grant failed" >&2
  exit 1
fi
if ! grep --quiet -E '^ testuser +.*actions=CREATE' <<<"$out"; then
  echo "$out" | tail -20 >&2
  echo "user_permission does not list testuser with CREATE" >&2
  exit 1
fi
echo "testuser may create tables"
