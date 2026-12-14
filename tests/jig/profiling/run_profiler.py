#!/usr/bin/env python3
"""Usage: run_profiler.py <role> <port>

Profiles one HBase role for a second through its `/prof` endpoint and reads the stacks
async-profiler sampled, waiting until it has written them.
"""

import re
import sys
import time

import requests

DURATION_IN_SEC = 1
# How long the output may take to appear after the profile's duration.
OUTPUT_DEADLINE_IN_SEC = 30
# The package of each role's own code, which some sampled stack of that role's JVM runs through.
PACKAGES = {
    "master": "org/apache/hadoop/hbase/master/",
    "regionserver": "org/apache/hadoop/hbase/regionserver/",
    "restserver": "org/apache/hadoop/hbase/rest/",
}


def fail(message):
    print(message, file=sys.stderr)
    sys.exit(1)


role, port = sys.argv[1], sys.argv[2]
service_url = f"http://test-hbase-{role}-default-headless:{port}"

# `wall`, since an idle JVM gives `cpu` no samples in a second. `collapsed`, one line per sampled
# stack, since the flame graph's HTML differs between the async-profiler versions the HBase
# versions bundle.
started = requests.get(
    f"{service_url}/prof?event=wall&output=collapsed&duration={DURATION_IN_SEC}",
    timeout=30,
)
if started.status_code != 202:
    fail(
        f"{started.url}: {started.status_code}, expected 202 with the profile started\n{started.text}"
    )

refresh = started.headers.get("Refresh", "")
match = re.fullmatch(
    r"(\d+);(/prof-output-hbase/async-prof-pid-\d+-wall-\d+\.collapsed)", refresh
)
if not match:
    fail(
        f"{started.url}: Refresh header '{refresh}', expected '<seconds>;/prof-output-hbase/async-prof-pid-<pid>-wall-<n>.collapsed'"
    )
# The servlet's Refresh is the duration it profiles for, so this is the `duration` parameter taken.
if int(match.group(1)) != DURATION_IN_SEC:
    fail(
        f"{started.url}: Refresh header '{refresh}', expected the {DURATION_IN_SEC}s asked for"
    )
time.sleep(int(match.group(1)))

# ProfileOutputServlet answers 200 with a Refresh header until the file is there, and for a file
# that is never written too, so the status says nothing until the header is gone.
output_url = f"{service_url}{match.group(2)}"
deadline = time.monotonic() + OUTPUT_DEADLINE_IN_SEC
while True:
    output = requests.get(output_url, timeout=30)
    if output.status_code != 200:
        fail(f"{output_url}: {output.status_code}\n{output.text[:500]}")
    if "Refresh" not in output.headers:
        break
    if time.monotonic() > deadline:
        fail(
            f"{output_url}: no profile {OUTPUT_DEADLINE_IN_SEC}s after the profile's end: {output.text[:500]}"
        )
    time.sleep(2)

stacks = [line for line in output.text.splitlines() if re.fullmatch(r"\S.* \d+", line)]
own = [stack for stack in stacks if PACKAGES[role] in stack]
if not own:
    fail(
        f"{output_url}: {len(stacks)} sampled stacks, none through {PACKAGES[role]}:\n{output.text[:1000]}"
    )
print(f"{role}: {len(stacks)} sampled stacks, {len(own)} through {PACKAGES[role]}")
