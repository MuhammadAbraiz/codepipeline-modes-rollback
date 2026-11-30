"""REAL AWS. Overlapping releases and rollbacks in each CodePipeline mode. One role, deleted with the stack.

Usage: python -m awslab.run RUN_NAME smoke|all
smoke = one QUEUED pipeline ships v1 (checks the permissions). all = every test.
"""
import hashlib
import io
import json
import os
import re
import signal
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from botocore.exceptions import ClientError

from awslab.common import PREFIX, PROJECT, REGION, down, leftovers, make_clients, run_name

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / "results/raw"
MASK = [(re.compile(r"\d{12}"), "<ACCOUNT>")]


def clean(value):
    text = json.dumps(value, default=str)
    for pattern, new in MASK:
        text = pattern.sub(new, text)
    return json.loads(text)


def err(e):
    return {"code": e.response["Error"]["Code"], "message": e.response["Error"]["Message"]}


class Pipe:
    def __init__(self, c, name, role, mode, label):
        self.c, self.cp, self.mode = c, c["codepipeline"], mode
        self.run, self.role, self.name = name, role, f"{name}-{label}"
        self.label, self.versions = label, {}

    def definition(self, on_failure=None):
        def action(name, category, provider, **kw):
            return {"name": name, "actionTypeId": {"category": category, "owner": "AWS", "provider": provider,
                                                   "version": "1"}, **kw}
        deploy = {"name": "Deploy", "actions": [action(
            "Deploy", "Deploy", "S3", inputArtifacts=[{"name": "App"}],
            configuration={"BucketName": f"{self.run}-dst", "ObjectKey": self.label, "Extract": "true"})]}
        if on_failure:
            deploy["onFailure"] = {"result": on_failure}
        return {"name": self.name, "pipelineType": "V2", "executionMode": self.mode, "roleArn": self.role,
                "artifactStore": {"type": "S3", "location": f"{self.run}-art"},
                "stages": [
                    {"name": "Source", "actions": [action(
                        "Source", "Source", "S3", outputArtifacts=[{"name": "App"}],
                        configuration={"S3Bucket": f"{self.run}-src", "S3ObjectKey": f"{self.label}.zip",
                                       "PollForSourceChanges": "false"})]},
                    {"name": "Approve", "actions": [action("Approve", "Approval", "Manual")]},
                    deploy]}

    def create_pipeline(self, **kw):
        return self.cp.create_pipeline(pipeline=self.definition(**kw), tags=[
            {"key": "project", "value": PROJECT}, {"key": "owner", "value": os.environ["OWNER_TAG"]},
            {"key": "run-id", "value": self.run.removeprefix(PREFIX)}])

    def upload(self, version):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("version.txt", version)
        self.c["s3"].put_object(Bucket=f"{self.run}-src", Key=f"{self.label}.zip", Body=buf.getvalue())

    def wait(self, check, what, seconds=240):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            got = check()
            if got:
                return got
            time.sleep(3)
        raise TimeoutError(f"{self.label}: {what}")

    def executions(self):
        pages = self.cp.get_paginator("list_pipeline_executions").paginate(pipelineName=self.name)
        return [e for p in pages for e in p["pipelineExecutionSummaries"]]

    def status(self, ex):
        return next((e["status"] for e in self.executions() if e["pipelineExecutionId"] == ex), None)

    def statuses(self):
        return {self.versions[e["pipelineExecutionId"]]: e["status"] for e in self.executions()
                if e["pipelineExecutionId"] in self.versions}

    def actions(self, ex):
        """A new execution's ID can take a moment to be found. Treat that as no actions yet; callers wait and time out."""
        pages = self.cp.get_paginator("list_action_executions").paginate(
            pipelineName=self.name, filter={"pipelineExecutionId": ex})
        try:
            return [a for p in pages for a in p["actionExecutionDetails"]]
        except ClientError as e:
            if e.response["Error"]["Code"] == "PipelineExecutionNotFoundException":
                return []
            raise

    def deployed(self):
        try:
            return self.c["s3"].get_object(Bucket=f"{self.run}-dst", Key=f"{self.label}/version.txt")["Body"].read().decode()
        except ClientError as e:
            return err(e)["code"]

    def source_done(self, ex):
        def check():
            src = [a for a in self.actions(ex) if a["stageName"] == "Source"]
            if any(a["status"] == "Failed" for a in src):
                raise RuntimeError(f"{self.label}: source failed: " + json.dumps(clean(src[0].get("output", {}))))
            return any(a["status"] == "Succeeded" for a in src)
        self.wait(check, "source to finish")

    def create(self, version):
        self.upload(version)
        self.create_pipeline()
        ex = self.wait(self.executions, "first execution")[0]["pipelineExecutionId"]
        self.versions[ex] = version
        self.source_done(ex)
        return ex

    def start(self, version):
        self.upload(version)
        ex = self.cp.start_pipeline_execution(name=self.name)["pipelineExecutionId"]
        self.versions[ex] = version
        self.source_done(ex)
        return ex

    # Approvals. PARALLEL uses externalExecutionId from ListActionExecutions, as AWS documents.
    def state_approval(self):
        for stage in self.cp.get_pipeline_state(name=self.name)["stageStates"]:
            if stage["stageName"] == "Approve":
                for a in stage.get("actionStates", []):
                    le = a.get("latestExecution", {})
                    if le.get("status") == "InProgress" and le.get("token"):
                        return stage.get("latestExecution", {}).get("pipelineExecutionId"), le["token"]
        return None

    def action_approval(self, ex):
        for a in self.actions(ex):
            if a["stageName"] == "Approve" and a["status"] == "InProgress":
                return a.get("output", {}).get("executionResult", {}).get("externalExecutionId")
        return None

    def token_for(self, ex):
        if self.mode == "PARALLEL":
            return self.wait(lambda: self.action_approval(ex), "PARALLEL approval ID")
        return self.wait(lambda: (self.state_approval() or (None,))[0] == ex and self.state_approval(), "approval")[1]

    def approve(self, ex, token=None):
        self.cp.put_approval_result(pipelineName=self.name, stageName="Approve", actionName="Approve",
                                    token=token or self.token_for(ex), result={"summary": "lab", "status": "Approved"})
        self.wait(lambda: self.status(ex) not in (None, "InProgress"), "release to finish")
        failed = [clean(a.get("output", {})) for a in self.actions(ex) if a["status"] == "Failed"]
        if failed:
            raise RuntimeError(f"{self.label}: an action failed: {json.dumps(failed)}")

    def ship(self, version, first=False):
        ex = self.create(version) if first else self.start(version)
        self.approve(ex)
        if self.status(ex) != "Succeeded" or self.deployed() != version:
            raise RuntimeError(f"{self.label}: {version} didn't ship")
        return ex

    def try_rollback(self, target):
        try:
            new = self.cp.rollback_stage(pipelineName=self.name, stageName="Deploy",
                                         targetPipelineExecutionId=target)["pipelineExecutionId"]
        except ClientError as e:
            return None, {"accepted": False, **err(e), "deployed": self.deployed()}
        self.versions[new] = f"rollback to {self.versions.get(target, '?')}"
        self.wait(lambda: self.status(new) not in (None, "InProgress"), "rollback to finish")
        return new, {"accepted": True, "status": self.status(new), "deployed": self.deployed()}


def overlap(make, mode):
    p = make(mode, "overlap-" + mode.lower())
    p.ship("v1", first=True)
    ids = {}
    for v in ("v2", "v3", "v4"):
        ids[v] = p.start(v)
        time.sleep(15)
    waiting, seen, timeline = p.statuses(), p.state_approval(), []
    in_state = p.versions.get(seen[0], "unknown") if seen else None
    for v, ex in ids.items():
        if mode != "PARALLEL":
            try:
                p.wait(lambda: p.status(ex) == "Superseded" or (p.state_approval() or (None,))[0] == ex,
                       "turn", seconds=90)
            except TimeoutError:
                timeline.append({"release": v, "result": "no approval appeared", "status": p.status(ex)})
                continue
            if p.status(ex) == "Superseded":
                timeline.append({"release": v, "result": "superseded, not approved"})
                continue
        elif v != "v4":
            continue  # PARALLEL: approve only v4, as in the emulator test
        p.approve(ex)
        timeline.append({"release": v, "result": "approved", "deployed_after": p.deployed()})
    return {"baseline": "v1", "while_waiting": waiting, "approval_in_pipeline_state": in_state,
            "timeline": timeline, "final_statuses": p.statuses(), "final_deployed": p.deployed()}


def parallel_out_of_order(make):
    p = make("PARALLEL", "par-order")
    p.ship("v1", first=True)
    ids = {v: p.start(v) for v in ("v2", "v3")}
    tokens = {v: p.token_for(ex) for v, ex in ids.items()}
    state_has_token = p.state_approval() is not None
    timeline = []
    for v in ("v3", "v2"):
        p.approve(ids[v], tokens[v])
        timeline.append({"approved": v, "deployed_after": p.deployed()})
    return {"token_in_pipeline_state": state_has_token, "approval_ids_differ": len(set(tokens.values())) == 2,
            "timeline": timeline, "final_statuses": p.statuses(), "final_deployed": p.deployed()}


def rollback(make, mode):
    p = make(mode, "rollback-" + mode.lower())
    v1 = p.ship("v1", first=True)
    p.ship("v2")
    new, first = p.try_rollback(v1)
    return {"to_v1": first, "to_the_rollback": p.try_rollback(new)[1] if new else "not tried"}


def edited(make, edit):
    p = make("QUEUED", "edit-" + edit.split()[0])
    v1 = p.ship("v1", first=True)
    p.ship("v2")
    d = p.cp.get_pipeline(name=p.name)["pipeline"]
    before = d["version"]
    if edit == "variable":
        d["variables"] = [{"name": "NOTE", "defaultValue": "x"}]
    elif edit == "mode to SUPERSEDED":
        d["executionMode"] = p.mode = "SUPERSEDED"
    elif edit == "rename source":
        d["stages"][0]["actions"][0]["name"] = "SourceRenamed"
    after = p.cp.update_pipeline(pipeline=d)["pipeline"]["version"]
    out = {"edit": edit, "pipeline_version": [before, after], "to_v1_from_before_edit": p.try_rollback(v1)[1]}
    if edit != "none":
        v3 = p.ship("v3")
        p.ship("v4")
        out["after_v3_and_v4_back_to_v3"] = p.try_rollback(v3)[1]
    return out


def on_failure(make, mode):
    p = make(mode, "onfail-" + mode.lower())
    p.upload("v1")
    try:
        p.create_pipeline(on_failure="ROLLBACK")
        return {"accepted": True}
    except ClientError as e:
        return {"accepted": False, **err(e)}


def smoke(make):
    p = make("QUEUED", "smoke")
    p.ship("v1", first=True)
    return {"deployed": p.deployed(), "statuses": p.statuses()}


MODES = ("SUPERSEDED", "QUEUED", "PARALLEL")
TESTS = {
    **{f"overlap {m}": (overlap, m) for m in MODES},
    "PARALLEL newest approved first": (parallel_out_of_order,),
    **{f"rollback {m}": (rollback, m) for m in MODES},
    **{f"edit {e}": (edited, e) for e in ("none", "variable", "rename source", "mode to SUPERSEDED")},
    **{f"onFailure=ROLLBACK {m}": (on_failure, m) for m in ("QUEUED", "PARALLEL")},
}


def work(c, name, raw, which):
    c["cloudformation"].create_stack(
        StackName=name, TemplateBody=(HERE / "template.yaml").read_text(), Capabilities=["CAPABILITY_IAM"],
        Parameters=[{"ParameterKey": "Name", "ParameterValue": name}],
        Tags=[{"Key": "project", "Value": PROJECT}, {"Key": "owner", "Value": os.environ["OWNER_TAG"]},
              {"Key": "run-id", "Value": name.removeprefix(PREFIX)}])
    c["cloudformation"].get_waiter("stack_create_complete").wait(
        StackName=name, WaiterConfig={"Delay": 5, "MaxAttempts": 120})
    role = c["cloudformation"].describe_stacks(StackName=name)["Stacks"][0]["Outputs"][0]["OutputValue"]
    time.sleep(15)  # a new role can take a few seconds to work everywhere

    def make(mode, label):
        return Pipe(c, name, role, mode, label)
    tests = {"smoke": (smoke,)} if which == "smoke" else TESTS
    failures = 0
    with ThreadPoolExecutor(4) as pool:
        jobs = {k: pool.submit(f, make, *a) for k, (f, *a) in tests.items()}
        for k, job in jobs.items():
            try:
                row = {"test": k, "result": clean(job.result())}
            except Exception as e:  # keep the other tests, and report this one
                failures += 1
                row = {"test": k, "error": clean(f"{type(e).__name__}: {e}")}
            with open(raw / "results.jsonl", "a") as f:
                f.write(json.dumps(row) + "\n")
            print(k, "FAILED" if "error" in row else "saved", flush=True)
    return 4 if failures else 0


def main(run, which):
    if os.environ.get("IAM_ROLES_APPROVED") != "yes" or not os.environ.get("OWNER_TAG"):
        raise RuntimeError("This creates an IAM role. Set IAM_ROLES_APPROVED=yes and OWNER_TAG only with approval")
    name, c = run_name(), make_clients()
    raw = OUT / run
    raw.mkdir(parents=True)

    def save(label, data):
        (raw / f"{label}.json").write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    clear, report = leftovers(c)
    save("leftovers-before", report)
    if not clear:
        print("Leftovers found, or a check failed. Not starting.")
        return 2
    (raw / "run-id.txt").write_text(name.removeprefix(PREFIX) + "\n")
    save("code-hashes", {f.name: hashlib.sha256(f.read_bytes()).hexdigest()
                         for f in sorted(HERE.iterdir()) if f.is_file()})
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda n, _: sys.exit(128 + n))
    code, clean_up = 1, False
    try:
        code = work(c, name, raw, which)
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(sig, signal.SIG_IGN)
        try:
            down(c, name)
            clean_up = True
        finally:
            clear, report = leftovers(c)
            save("leftovers-after", report)
            if not (clean_up and clear):
                print("CLEANUP PROBLEM: check the AWS Console now")
    return code if clean_up and clear else 1


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[2] not in ("smoke", "all"):
        sys.exit("use: RUN_NAME smoke|all")
    sys.exit(main(*sys.argv[1:]))
