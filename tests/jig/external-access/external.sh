#!/usr/bin/env bash
# Usage: external.sh advertised <master>,<master> <region server>,<region server>
#        external.sh round-trip <region server> <region server>
#        external.sh rest <rest server>
#
# Each server is `<address>:<port>` as its Listener reports it. Runs in a client that has only the
# discovery ConfigMap, so it reaches a master or a region server only where HBase says it is.
set -euo pipefail

out=""
# Runs the JRuby on stdin in the HBase shell and fails with its output unless it succeeded.
shell() {
  if ! out=$(/stackable/hbase/bin/hbase shell --noninteractive 2>&1); then
    echo "$out" | grep -vE '^\s+(\S+ )?at ' | tail -20 >&2
    echo "HBase shell failed" >&2
    exit 1
  fi
}

# The lines of the last output that start with `$1 `, without that prefix, sorted.
lines() {
  sed -n "s/^$1 //p" <<<"$out" | sort
}

case $1 in
  advertised)
    shell <<'RUBY'
conn = org.apache.hadoop.hbase.client.ConnectionFactory.createConnection(org.apache.hadoop.hbase.HBaseConfiguration.create)
metrics = conn.getAdmin.getClusterMetrics
puts "master #{metrics.getMasterName.getAddress}"
metrics.getBackupMasterNames.each { |s| puts "master #{s.getAddress}" }
metrics.getLiveServerMetrics.keySet.each { |s| puts "regionserver #{s.getAddress}" }
conn.close
RUBY
    for role in master regionserver; do
      [ $role = master ] && expected=$2 || expected=$3
      expected=$(tr , '\n' <<<"$expected" | sort)
      if [ "$(lines $role)" != "$expected" ]; then
        echo "HBase's ${role}s: $(lines $role | paste -sd ' ')" >&2
        echo "expected their Listeners' addresses: $(paste -sd ' ' <<<"$expected")" >&2
        exit 1
      fi
    done
    echo "masters and region servers are where their Listeners say"
    ;;

  round-trip)
    # One region on each region server, a row in each, and each row read back from the server
    # it was written to.
    shell <<RUBY
conn = org.apache.hadoop.hbase.client.ConnectionFactory.createConnection(org.apache.hadoop.hbase.HBaseConfiguration.create)
admin = conn.getAdmin
name = org.apache.hadoop.hbase.TableName.valueOf('external')
family = 'cf'.to_java_bytes
admin.createTable(
  org.apache.hadoop.hbase.client.TableDescriptorBuilder.newBuilder(name)
    .setColumnFamily(org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder.of(family)).build,
  ['m'.to_java_bytes].to_java(Java::byte[]))
servers = admin.getClusterMetrics.getLiveServerMetrics.keySet.to_a
regions = admin.getRegions(name).to_a.sort_by { |r| r.getStartKey.to_s }
[['a', '$2'], ['z', '$3']].each_with_index do |(row, address), i|
  server = servers.find { |s| s.getAddress.toString == address }
  raise "no live region server at #{address}" unless server
  admin.move(regions[i].getEncodedNameAsBytes, server)
end
table = conn.getTable(name)
locator = conn.getRegionLocator(name)
[['a', '$2'], ['z', '$3']].each do |row, address|
  table.put(org.apache.hadoop.hbase.client.Put.new(row.to_java_bytes).addColumn(family, 'q'.to_java_bytes, "value-#{row}".to_java_bytes))
  value = String.from_java_bytes(table.get(org.apache.hadoop.hbase.client.Get.new(row.to_java_bytes)).getValue(family, 'q'.to_java_bytes))
  puts "row #{row} #{locator.getRegionLocation(row.to_java_bytes, true).getServerName.getAddress} #{value}"
end
conn.close
RUBY
    expected=$(printf 'a %s value-a\nz %s value-z\n' "$2" "$3")
    if [ "$(lines row)" != "$expected" ]; then
      echo "read back (row, region server, value): $(lines row | paste -sd ';')" >&2
      echo "expected: $(paste -sd ';' <<<"$expected")" >&2
      exit 1
    fi
    echo "row a through $2, row z through $3"
    ;;

  rest)
    # Writes a row through the REST server, then reads it and the round trip's row `a` back.
    # `-q` skips the image's .curlrc, whose `retry` repeats a refused connection for 20 minutes.
    url="http://$2/external"
    row=rest-${2##*:}
    curl -q --fail --silent --show-error --max-time 30 -X PUT -H 'Content-Type: application/octet-stream' \
      --data-binary "value-$row" "$url/$row/cf:q"
    for expected in "$row:value-$row" "a:value-a"; do
      got=$(curl -q --fail --silent --show-error --max-time 30 -H 'Accept: application/octet-stream' "$url/${expected%%:*}/cf:q")
      if [ "$got" != "${expected#*:}" ]; then
        echo "row ${expected%%:*} through $2: '$got', expected '${expected#*:}'" >&2
        exit 1
      fi
    done
    echo "wrote and read through $2"
    ;;

  *)
    echo "unknown claim $1" >&2
    exit 2
    ;;
esac
