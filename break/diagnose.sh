#!/usr/bin/env bash
# Evidence collector: what does the cluster think is happening? (read-only, safe to run any time)
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
echo "--- containers (docker's view) ---"
docker compose ps
echo "--- Spark master's view: workers ---"
docker compose exec -T node0 python3 - <<'PY'
import json, urllib.request as u
d = json.load(u.urlopen("http://localhost:8080/json"))
for w in d["workers"]:
    print(f'{w["id"][-20:]:>20}  {w["state"]:6}  cores {w["coresused"]}/{w["cores"]}  mem {w["memoryused"]}/{w["memory"]} MB')
print("--- Spark master's view: applications ---")
apps = d.get("activeapps", [])
if not apps:
    print("(no active applications)")
for a in apps:
    print(f'{a["name"]:20}  state={a["state"]:8}  cores granted={a["cores"]}  executor memory asked={a.get("memoryperexecutor", a.get("memoryperslave"))} MB')
PY
