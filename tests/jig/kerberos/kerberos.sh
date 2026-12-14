#!/usr/bin/env bash
# Usage: kerberos.sh <claim>
#
# Runs in the client, which has the keytabs of testuser and stranger, and checks one claim about
# what HBase does with or without a Kerberos ticket. The HBase shell runs with `--noninteractive`, so
# it stops at the first command that fails and exits non-zero.
set -euo pipefail

claim=$1

namespace=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)
realm=$(grep -oP 'default_realm = \K.*' /stackable/kerberos/krb5.conf)

# The HDFS discovery files spell the realm `${env.KERBEROS_REALM}`, which config-utils does not
# resolve, so it is substituted here. config-utils reads it from the environment
# for hbase-site.xml's `${env:KERBEROS_REALM}`.
export KERBEROS_REALM=$realm
sed -e "s/\${env.KERBEROS_REALM}/$realm/g" /stackable/conf/hdfs_mount/core-site.xml > /stackable/conf/hbase/core-site.xml
sed -e "s/\${env.KERBEROS_REALM}/$realm/g" /stackable/conf/hdfs_mount/hdfs-site.xml > /stackable/conf/hbase/hdfs-site.xml
cp /stackable/conf/hbase_mount/hbase-site.xml /stackable/conf/hbase/hbase-site.xml
config-utils template /stackable/conf/hbase/hbase-site.xml > /dev/null

# Each claim gets its own credentials cache, so no claim runs on another's ticket.
export KRB5CCNAME=/tmp/krb5cc_$claim
rm -f "$KRB5CCNAME"
kinit_as() {
  kinit -kt /stackable/kerberos/keytab "$1/access-hbase.$namespace.svc.cluster.local"
}

out=""
# Runs the commands on stdin and fails with the output unless all of them succeed.
allowed() {
  if ! out=$(/stackable/hbase/bin/hbase shell --noninteractive 2>&1); then
    echo "$out" | grep -vE '^\s+(\S+ )?at ' | tail -20 >&2
    echo "$claim: refused or failed, expected every command to succeed" >&2
    exit 1
  fi
}

# Fails unless the last output holds a line matching the pattern.
expect() {
  if ! grep --quiet --extended-regexp -- "$1" <<<"$out"; then
    echo "$out" | tail -20 >&2
    echo "$claim: $2: no line matching '$1'" >&2
    exit 1
  fi
}

case $claim in
  no-ticket)
    # What a client without a ticket sends: the connection preamble with SIMPLE (80) as its
    # authentication. The HBase client refuses to send it without a ticket when it is configured for
    # Kerberos, so asking the shell would show the client's refusal, not the server's.
    for server in test-hbase-master-default-0-listener:16000 test-hbase-regionserver-default-0-listener:16020; do
      reply=$(python3 - "${server%:*}" "${server#*:}" <<'PYTHON'
import socket
import sys

connection = socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=10)
connection.sendall(b"HBas\x00\x50")
reply = b""
try:
    while chunk := connection.recv(4096):
        reply += chunk
except socket.timeout:
    reply += b" (no more for 10s)"
print("".join(c if c.isprintable() else "." for c in reply.decode("latin-1")))
PYTHON
)
      if ! grep --quiet 'AccessDeniedException.*Authentication is required' <<<"$reply"; then
        echo "$claim: $server answered a SIMPLE connection with '$reply', expected AccessDeniedException: Authentication is required" >&2
        exit 1
      fi
    done
    ;;
  whoami)
    # The principal HBase authenticated, realm included.
    kinit_as testuser
    allowed <<'SHELL'
whoami
SHELL
    expect "^testuser/access-hbase\.$namespace\.svc\.cluster\.local@$realm \(auth:KERBEROS\)$" "whoami"
    ;;
  create-as-stranger | create-as-testuser)
    # A table named after the principal: stranger, authenticated without the grant testuser has,
    # is refused, and the step's `rejected:` says what the refusal has to show. testuser is its
    # control.
    user=${claim#create-as-}
    kinit_as "$user"
    /stackable/hbase/bin/hbase shell --noninteractive <<SHELL
create '$user', 'cf1'
SHELL
    ;;
  round-trip)
    kinit_as testuser
    allowed <<'SHELL'
create 'test', 'cf1'
put 'test', 'row1', 'cf1', 42
put 'test', 'row2', 'cf1', 43
put 'test', 'row3', 'cf1', 44
scan 'test'
count 'test'
SHELL
    for row in 1 2 3; do
      expect "^ row$row +column=cf1:, timestamp=.*, value=4$((row + 1))$" "scan of row$row"
    done
    expect '^3 row\(s\)' "count of test"
    ;;
  rest)
    # Without a ticket the REST server refuses with an offer of Negotiate, with one it serves the
    # row the round trip wrote. `-q` skips the image's .curlrc, whose `fail` turns the 401 into an
    # error and whose `retry` repeats a refused connection for 20 minutes.
    url="https://test-hbase-restserver-default-headless.$namespace.svc.cluster.local:8080/test/row1/cf1:"
    headers=$(curl -q --silent --insecure --max-time 30 --output /dev/null --dump-header - "$url")
    if ! grep --quiet ' 401' <<<"$(head -1 <<<"$headers")" \
      || ! grep --quiet --ignore-case '^www-authenticate: negotiate' <<<"$headers"; then
      echo "$headers" >&2
      echo "$claim: expected 401 with an offer of Negotiate without a ticket" >&2
      exit 1
    fi
    kinit_as testuser
    got=$(curl -q --fail --silent --show-error --insecure --max-time 30 --negotiate --user : \
      -H 'Accept: application/octet-stream' "$url")
    if [ "$got" != 42 ]; then
      echo "$claim: row1 through the REST server with a ticket: '$got', expected '42'" >&2
      exit 1
    fi
    ;;
  *)
    echo "unknown claim $claim" >&2
    exit 2
    ;;
esac
echo "$claim"
