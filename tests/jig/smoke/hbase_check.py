#!/usr/bin/env python
# Usage:
#   hbase_check.py cluster <namespace> <hbase version>
#   hbase_check.py round-trip <namespace>
#
# `cluster` checks what HBase reports about itself: the version it runs, one active and one backup
# master, and both region servers live. `round-trip` creates a table per compression codec through
# the first REST server, writes rows, reads them back through the second, and checks the table's
# directory is on the HDFS whose discovery ConfigMap is mounted at HDFS_SITE.
import base64
import sys
import xml.etree.ElementTree as ET

import requests

HDFS_SITE = "/stackable/conf/hdfs/hdfs-site.xml"
JSON = {"Accept": "application/json", "Content-Type": "application/json"}
ROWS = {f"row-{i}": f"value {i} written by the jig smoke test" for i in range(3)}


def pod_url(namespace: str, role: str, index: int, port: int) -> str:
    return (
        f"http://test-hbase-{role}-default-{index}."
        f"test-hbase-{role}-default-headless.{namespace}.svc.cluster.local:{port}"
    )


def b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def unb64(text: str) -> str:
    return base64.b64decode(text).decode()


def check_cluster(namespace: str, version: str) -> None:
    rest = pod_url(namespace, "restserver", 0, 8080)
    response = requests.get(f"{rest}/version/cluster", headers=JSON, timeout=10)
    response.raise_for_status()
    # `3.0.0-stackable0.0.0-dev`: the product version, then the image's.
    running = response.json()["Version"]
    if running.split("-")[0] != version:
        sys.exit(f"expected HBase {version}, the cluster runs {running}")

    masters = {}
    for index in range(2):
        url = pod_url(namespace, "master", index, 16010)
        response = requests.get(
            f"{url}/jmx?qry=Hadoop:service=HBase,name=Master,sub=Server", timeout=10
        )
        response.raise_for_status()
        masters[url] = response.json()["beans"][0]["tag.isActiveMaster"]
    if sorted(masters.values()) != ["false", "true"]:
        sys.exit(
            f"expected one active and one backup master, got isActiveMaster {masters}"
        )

    response = requests.get(f"{rest}/status/cluster", headers=JSON, timeout=10)
    response.raise_for_status()
    status = response.json()
    live = sorted(node["name"] for node in status["LiveNodes"])
    dead = status["DeadNodes"]
    if len(live) != 2 or dead:
        sys.exit(
            f"expected two live region servers and no dead ones, got {live}, dead {dead}"
        )
    print(f"HBase {running}, masters isActiveMaster {masters}, region servers {live}")


def hdfs_has(path: str) -> bool:
    properties = {
        p.findtext("name"): p.findtext("value")
        for p in ET.parse(HDFS_SITE).iter("property")
    }
    nameservice = properties["dfs.nameservices"]
    for namenode in properties[f"dfs.ha.namenodes.{nameservice}"].split(","):
        address = properties[f"dfs.namenode.http-address.{nameservice}.{namenode}"]
        # A standby namenode answers 403, so only the active one can say yes.
        response = requests.get(
            f"http://{address}/webhdfs/v1{path}?op=GETFILESTATUS&user.name=stackable",
            timeout=10,
        )
        if response.status_code == 200:
            return response.json()["FileStatus"]["type"] == "DIRECTORY"
    return False


def round_trip(namespace: str) -> None:
    writer = pod_url(namespace, "restserver", 0, 8080)
    reader = pod_url(namespace, "restserver", 1, 8080)
    for compression in ["NONE", "SNAPPY", "GZ"]:
        table = f"smoke_{compression.lower()}"
        schema = {
            "name": table,
            "ColumnSchema": [{"name": "cf", "COMPRESSION": compression}],
        }
        response = requests.put(
            f"{writer}/{table}/schema", json=schema, headers=JSON, timeout=60
        )
        if response.status_code not in (200, 201):
            sys.exit(
                f"creating {table} answered {response.status_code}: {response.text}"
            )

        response = requests.get(f"{reader}/{table}/schema", headers=JSON, timeout=10)
        response.raise_for_status()
        family = response.json()["ColumnSchema"][0]
        if family["COMPRESSION"] != compression:
            sys.exit(
                f"{table} has compression {family['COMPRESSION']}, expected {compression}"
            )

        cells = {
            "Row": [
                {
                    "key": b64(key),
                    "Cell": [{"column": b64("cf:value"), "$": b64(value)}],
                }
                for key, value in ROWS.items()
            ]
        }
        response = requests.put(
            f"{writer}/{table}/fakerow", json=cells, headers=JSON, timeout=60
        )
        if response.status_code != 200:
            sys.exit(
                f"writing to {table} answered {response.status_code}: {response.text}"
            )

        response = requests.get(f"{reader}/{table}/*", headers=JSON, timeout=60)
        response.raise_for_status()
        read = {
            unb64(row["key"]): unb64(row["Cell"][0]["$"])
            for row in response.json()["Row"]
        }
        if read != ROWS:
            sys.exit(f"{table} read back {read}, expected {ROWS}")

        if not hdfs_has(f"/hbase/data/default/{table}"):
            sys.exit(f"{table} has no directory under /hbase/data/default on HDFS")

        response = requests.delete(f"{writer}/{table}/schema", timeout=60)
        response.raise_for_status()
        print(
            f"{table}: {len(read)} rows written through restserver-0, read back through restserver-1"
        )


def main() -> None:
    command, args = sys.argv[1], sys.argv[2:]
    if command == "cluster":
        check_cluster(args[0], args[1])
    elif command == "round-trip":
        round_trip(args[0])
    else:
        sys.exit(f"unknown command {command}")


if __name__ == "__main__":
    main()
