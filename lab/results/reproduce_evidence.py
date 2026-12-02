"""Generate measured evidence from the learner implementation; run from repo root."""
import json
import platform
import subprocess
import sys
from pathlib import Path
from importlib.metadata import version

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "lab" / "src"))

import template as lab
from pipeline_engine import LocalKafkaBroker, LocalSchemaRegistry, SourceDatabase


def main():
    db = SourceDatabase()
    order = {
        "shipment_id": "LX-EVIDENCE-1", "depot_id": "HN-CG",
        "cod_amount_vnd": 620000, "status": "CREATED", "updated_at_ms": 1764665100000,
    }
    lab.write_order_and_outbox_atomic(db, order, "evt-evidence-1")
    broker = LocalKafkaBroker()
    message = lab.route_outbox_event(broker, db.get_all_outbox_events()[0])
    failed_db = SourceDatabase()
    try:
        lab.write_order_and_outbox_atomic(failed_db, order, "evt-failed", fail_after_order=True)
    except RuntimeError as error:
        failure = str(error)
    else:
        raise AssertionError("Expected the injected transaction failure")
    assert not failed_db.get_all_orders() and not failed_db.get_all_outbox_events()
    assert message.headers == {"event_id": "evt-evidence-1", "event_type": "ShipmentCreated"}

    schemas = json.loads((lab.RAW_DATA_DIR / "schema_versions.json").read_text(encoding="utf-8"))
    registry = LocalSchemaRegistry(compatibility="BACKWARD")
    schema_results = {
        name: lab.check_schema_evolution_backward(registry, schemas["subject"], schemas[name])
        for name in ("v1_baseline", "v2_additive_with_default", "v3_breaking_required_no_default", "v4_breaking_type_change")
    }
    assert len(registry.get_all_versions(schemas["subject"])) == 2

    # Exercise every crash position, including delete and the final tombstone.
    event_count = len((lab.RAW_DATA_DIR / "logix_cod_events.jsonl").read_text(encoding="utf-8").splitlines())
    crash_positions = []
    for position in range(1, event_count + 1):
        result = lab.run_crash_and_replay_proof(crash_after_n=position)
        assert result["merge_matches_golden"], position
        crash_positions.append({
            "crash_after_n": position, "merge_matches_golden": result["merge_matches_golden"],
            "replay_extra_rows": result["replay_extra_rows"],
        })

    for default in (0, False, None):
        reg = LocalSchemaRegistry()
        lab.check_schema_evolution_backward(reg, "defaults", {"fields": []})
        result = lab.check_schema_evolution_backward(reg, "defaults", {
            "fields": [{"name": "extra", "type": "int", "required": True, "default": default}],
        })
        assert result["compatible"] and result["registered_version"] == 2

    evidence = {
        "code_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "environment": {
            "python": platform.python_version(), "platform": platform.platform(),
            "packages": {name: version(name) for name in ("pytest", "colorama", "iniconfig", "packaging", "pluggy", "pygments")},
        },
        "m1": lab.run_delete_visibility_drill(),
        "m2": {
            "committed_orders": len(db.get_all_orders()),
            "committed_outbox_events": len(db.get_all_outbox_events()),
            "injected_failure": failure,
            "orders_after_failure": len(failed_db.get_all_orders()),
            "outbox_after_failure": len(failed_db.get_all_outbox_events()),
            "routed_message": vars(message),
        },
        "m3": lab.run_crash_and_replay_proof(),
        "m4": lab.run_slot_hygiene_drill(),
        "m5": schema_results,
        "m5_registered_versions": len(registry.get_all_versions(schemas["subject"])),
        "additional_checks": {"all_crash_positions": crash_positions, "falsy_defaults_accepted": True},
    }
    output = ROOT / "lab" / "results" / "milestone-evidence.json"
    output.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
