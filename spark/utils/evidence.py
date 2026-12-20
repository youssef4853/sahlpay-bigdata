"""Persist measured results (timings, counts, stage numbers...) so the report only quotes real numbers."""
import json
import os
import platform
from datetime import datetime, timezone

RESULTS_DIR = os.environ.get("RESULTS_DIR", os.path.join(os.path.dirname(__file__), "..", "..", "results"))


def save_result(name, payload):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.abspath(os.path.join(RESULTS_DIR, f"{name}.json"))
    doc = {"generated_at": datetime.now(timezone.utc).isoformat(), "host": platform.node(), "data": payload}
    with open(path, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=2, default=str)
    print(f"[evidence] saved {path}")
    return path


def job_stage_summary(sc, group):
    """Return [{job_id, stage_ids, num_tasks}] for jobs run under setJobGroup(group) - real numbers from Spark."""
    tr = sc.statusTracker()
    out = []
    for jid in tr.getJobIdsForGroup(group):
        info = tr.getJobInfo(jid)
        if info is None:
            continue
        out.append({"job_id": jid, "status": str(info.status), "stage_ids": list(info.stageIds),
                    "num_stages": len(info.stageIds)})
    return out
