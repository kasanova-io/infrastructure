"""Generate a separate Compose override from the active node command."""
import argparse
import json
import subprocess
import shutil
import re

parser = argparse.ArgumentParser()
parser.add_argument("container")
parser.add_argument("--days", type=int, required=True)
parser.add_argument("--min-free-gib", type=int, required=True)
args = parser.parse_args()
node = json.loads(subprocess.check_output(["docker", "inspect", args.container]))[0]
service = node["Config"]["Labels"]["com.docker.compose.service"]
data, = [m["Source"] for m in node["Mounts"] if m["Destination"] == "/app/data"]
if shutil.disk_usage(data).free < args.min_free_gib * (1 << 30):
    raise SystemExit("Insufficient node volume headroom")
cmd = node["Config"]["Cmd"]
flag, = [s for s in cmd if re.fullmatch(r"--retention-period-days=\d+", s)]
if args.days <= int(flag.split("=")[1]):
    raise SystemExit("Expected an increase in retention")
cmd[cmd.index(flag)] = f"--retention-period-days={args.days}"
print(json.dumps({"services": {service: {"command": cmd}}}, indent=2))
