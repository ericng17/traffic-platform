"""Poll an explicitly labelled fixture deployment and save a smoke validation report."""

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--url", default="http://127.0.0.1:28000")
parser.add_argument("--nodes", type=int, default=144)
parser.add_argument("--timeout", type=int, default=240)
parser.add_argument("--output", default="data/validation/vps-smoke.json")
args = parser.parse_args()
deadline = time.monotonic() + args.timeout
token = os.environ.get("API_TOKEN", "")
headers = {"Authorization": "Bearer " + token} if token else {}
last_error = None
while time.monotonic() < deadline:
    request = urllib.request.Request(args.url + "/forecasts/latest", headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            result = json.load(response)
        if result["fixture"] and len(result["node_ids"]) == args.nodes and not result["stale"]:
            assert len(result["counts"]) == len(result["horizon_minutes"])
            assert all(len(step) == args.nodes for step in result["counts"])
            report = {k: result[k] for k in ("model_id", "graph_id", "deployment_id", "origin_utc",
                                             "data_age_seconds", "quality", "input_sha256")}
            report.update(nodes=args.nodes, fixture=True, passed=True)
            output = Path(args.output)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, indent=2))
            print(json.dumps(report))
            break
        last_error = "waiting for the new non-stale fixture forecast"
    except (urllib.error.URLError, KeyError, AssertionError) as error:
        last_error = str(error)
    time.sleep(2)
else:
    raise SystemExit("VPS smoke failed: " + str(last_error))
