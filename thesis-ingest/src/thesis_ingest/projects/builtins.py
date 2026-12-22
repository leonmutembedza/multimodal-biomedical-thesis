"""Adapt the original dataset services, keeping their native catalog lineage."""

import hashlib
import json


def execute(manifest, step_id):
    from thesis_ingest.services.ingestion import ingest_source
    from thesis_ingest.services.processing import process_gold, process_silver

    key, version = manifest["id"], manifest["version"]
    if step_id == "ingest":
        summary = ingest_source(key)
        layer = "bronze"
    elif step_id == "silver":
        result = process_silver(key, version)
        summary = {
            "run_id": result.run_id,
            "status": result.status,
            "accepted": result.output_count,
            "quarantined": result.quarantined_count,
            "promoted": result.promoted,
        }
        layer = "silver"
    elif step_id == "gold":
        summary = process_gold(key, version)
        layer = "gold"
    else:
        raise ValueError("Unknown reference task")
    if summary.get("status", "succeeded") != "succeeded" or not summary.get(
        "promoted", True
    ):
        raise RuntimeError(f"{key} {layer} did not complete successfully")
    # The digest covers this reference receipt. Native artifacts retain their own inventories.
    summary = json.loads(json.dumps(summary, default=str))
    return {
        "step_id": step_id,
        "layer": layer,
        "uri": f"catalog://{key}/{layer}/{summary['run_id']}",
        "sha256": hashlib.sha256(
            json.dumps(summary, sort_keys=True).encode()
        ).hexdigest(),
        "metrics": {"native_run": summary},
    }
