#!/usr/bin/env bash
# Usage: regions.sh create|moved
#
# `create` makes table t1 with 15 regions and one row in each, with the balancer off, and requires
# region server 0 to hold at least one of them, since the region mover has nothing to move
# otherwise. `moved` requires region server 1 to hold all 15 and every row to read back.
#
# Runs in a master pod, through the HBase shell.
set -euo pipefail

shell() {
  /stackable/hbase/bin/hbase shell --noninteractive 2>&1
}

regions_on() {
  echo "list_regions 't1'" | shell | grep -c "test-hbase-regionserver-default-$1" || true
}

case $1 in
  create)
    # HexStringSplit cuts 00000000-ffffffff into 15 equal ranges, the first ending at 11111111, so
    # rows 08, 18, ..., e8 land one in each region.
    puts=""
    for prefix in 0 1 2 3 4 5 6 7 8 9 a b c d e; do
      puts+="put 't1', '${prefix}8', 'f1:v', 'region ${prefix}'"$'\n'
    done
    shell <<EOF
balance_switch false
create 't1', 'f1', {NUMREGIONS => 15, SPLITALGO => 'HexStringSplit'}
$puts
EOF
    on_0=$(regions_on 0)
    if [ "$on_0" -eq 0 ]; then
      echo "region server 0 holds none of t1's regions, so there is nothing for its region mover to move" >&2
      exit 1
    fi
    echo "region server 0 holds $on_0 of t1's 15 regions"
    ;;
  moved)
    on_1=$(regions_on 1)
    if [ "$on_1" -ne 15 ]; then
      echo "list_regions 't1'" | shell >&2
      echo "region server 1 holds $on_1 of t1's 15 regions, expected all of them" >&2
      exit 1
    fi
    rows=$(echo "count 't1'" | shell | grep -oE '^[0-9]+ row\(s\)' || true)
    if [ "$rows" != "15 row(s)" ]; then
      echo "t1 counts '${rows}', expected 15 row(s)" >&2
      exit 1
    fi
    echo "region server 1 holds all 15 regions of t1, and its 15 rows read back"
    ;;
  *)
    echo "unknown command $1" >&2
    exit 2
    ;;
esac
