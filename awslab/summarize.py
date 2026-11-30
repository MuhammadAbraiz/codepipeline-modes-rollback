"""Summarize real AWS runs. Stops if any test is missing or failed, or if the runs don't match.

Usage: python -m awslab.summarize overlap|rollback RUN_FOLDER [RUN_FOLDER...]
"""
import json
import re
import sys
from pathlib import Path

from awslab.run import TESTS

IDS = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def load(folder):
    text = (Path(folder) / "results.jsonl").read_text()
    text = re.sub(r"cp-modes-[0-9a-f]{12}", "<RUN>", IDS.sub("<ID>", text))
    rows = [json.loads(line) for line in text.splitlines()]
    if any("error" in r for r in rows):
        raise SystemExit(f"{folder}: a test failed")
    if sorted(r["test"] for r in rows) != sorted(TESTS):
        raise SystemExit(f"{folder}: the tests aren't complete")
    return {r["test"]: r["result"] for r in rows}, (Path(folder) / "code-hashes.json").read_text()


def combine(folders):
    runs = [load(f) for f in folders]
    if len({code for _, code in runs}) != 1:
        raise SystemExit("the runs used different code")
    if len({json.dumps(r, sort_keys=True) for r, _ in runs}) != 1:
        raise SystemExit("the runs gave different results")
    return runs[0][0]


def say(r):
    return f"{'accepted' if r['accepted'] else r['code']}, live: {r['deployed']}"


def main(what, folders):
    r = combine(folders)
    print(f"Real AWS, us-west-2: {len(folders)} runs, same code, same results\n")
    if what == "overlap":
        for mode in ("SUPERSEDED", "QUEUED", "PARALLEL"):
            t = r[f"overlap {mode}"]
            print(f"{mode:<11}approved: {', '.join(x['release'] for x in t['timeline'] if x['result'] == 'approved')}")
            print(f"{'':<11}final: " + "  ".join(f"{v}={s}" for v, s in sorted(t["final_statuses"].items())))
            print(f"{'':<11}live: {t['final_deployed']}")
        t = r["PARALLEL newest approved first"]
        print("\nPARALLEL, approve v3 first, then v2")
        print(f"{'':<11}approval token in GetPipelineState: {'yes' if t['token_in_pipeline_state'] else 'no'}")
        for x in t["timeline"]:
            print(f"{'':<11}approved {x['approved']} -> live: {x['deployed_after']}")
        print(f"{'':<11}final: " + "  ".join(f"{v}={s}" for v, s in sorted(t["final_statuses"].items())))
    else:
        for mode in ("SUPERSEDED", "QUEUED", "PARALLEL"):
            t = r[f"rollback {mode}"]
            print(f"{mode:<11}v2 to v1: {say(t['to_v1'])}")
            print(f"{'':<11}to that rollback: {say(t['to_the_rollback'])}")
        print("\nQUEUED, edit the pipeline, then roll back to v1")
        for e in ("none", "variable", "rename source", "mode to SUPERSEDED"):
            t = r[f"edit {e}"]
            print(f"{e:<19}version {t['pipeline_version'][0]}->{t['pipeline_version'][1]}  {say(t['to_v1_from_before_edit'])}")
            if "after_v3_and_v4_back_to_v3" in t:
                print(f"{'':<19}after v3 and v4, back to v3: {say(t['after_v3_and_v4_back_to_v3'])}")
        print("\nCreate with onFailure=ROLLBACK")
        for mode in ("QUEUED", "PARALLEL"):
            t = r[f"onFailure=ROLLBACK {mode}"]
            print(f"{mode:<11}{'accepted' if t['accepted'] else t['code']}")


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("overlap", "rollback"):
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2:])
