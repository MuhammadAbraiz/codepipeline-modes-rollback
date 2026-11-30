"""Print a saved run as tables. Usage: summarize.py overlap|rollback OUTPUT.txt"""
import json
import sys

what, path = sys.argv[1], sys.argv[2]
rows = [json.loads(line) for line in open(path)]


def show(r):
    if r is None:
        return "-"
    return f"{'accepted' if r['accepted'] else r['code']}, deployed: {r['deployed']}"


if what == "overlap":
    print("v1 shipped first. v2, v3 and v4 were then started, with approvals left open.\n")
    for r in rows:
        if "while_v2_waits" in r:
            print(f"{r['mode']:<11}approved in order: {', '.join(a['approved'] for a in r['approvals'])}")
            print(f"{'':<11}final: " + "  ".join(f"{v}={s}" for v, s in sorted(r["final_statuses"].items())))
            print(f"{'':<11}deployed: {r['final_deployed']}")
    for r in rows:
        if r.get("test") == "PARALLEL, newest approved first":
            print("\nPARALLEL, separate test with v2 and v3. Tokens saved as each release started.")
            for a in r["approvals"]:
                print(f"{'':<11}approved {a['approved']} -> deployed: {a['deployed_after']}")
else:
    for r in rows:
        if r.get("test") == "rollback":
            print(f"{r['mode']:<11}v2 -> v1: {show(r['to_v1'])}")
            print(f"{'':<11}to that rollback: {show(r['to_the_rollback'])}")
    print("\nQUEUED, rolling back to v1 after a pipeline edit:")
    for r in rows:
        if r.get("test") == "rollback after edit":
            a, b = r["pipeline_version"]
            print(f"{r['edit']:<30}version {a}->{b}  {show(r['to_v1_from_before_edit'])}")
            if r["after_shipping_v3_and_v4_back_to_v3"]:
                print(f"{'  then ship v3, v4, back to v3':<30}{'':<14}{show(r['after_shipping_v3_and_v4_back_to_v3'])}")
    print()
    for r in rows:
        if r.get("test") == "create with onFailure=ROLLBACK":
            print(f"create {r['mode']} with onFailure=ROLLBACK: {'accepted' if r['accepted'] else r['code']}")
