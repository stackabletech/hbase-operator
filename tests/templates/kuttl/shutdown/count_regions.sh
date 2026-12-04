#!/usr/bin/env bash
#
# Count the number of regions on server 1.
# It should contain all 15 regions after region server 0 has been restarted.
#
# The first argument is the listener address and port of server 1 as "<address>,<port>,", which
# is the start of its server name. The pod name is not part of the server name if the listener
# exposes the region server on the node.
#
set -euo 'pipefail'
set -x

SERVER_1="$1"

REGION_COUNT_ON_1=$(echo "list_regions 't1'" | /stackable/hbase/bin/hbase shell --noninteractive | grep -cF " ${SERVER_1}")

test "${REGION_COUNT_ON_1}" -eq 15
