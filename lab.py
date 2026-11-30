"""EMULATOR ONLY. Overlapping releases and rollbacks in each CodePipeline execution mode.

S3 source -> manual approval -> S3 deploy. No Lambda or CodeBuild, so no pipeline code runs.
The IAM role exists only inside the local emulator.
"""
import io
import json
import os
import sys
import time
import zipfile
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

ACCOUNT = "000000000000"
REGION = "us-west-2"


def make_clients():
    endpoint = os.environ.get("AWS_ENDPOINT_URL", "")
    if urlparse(endpoint).hostname != "127.0.0.1":
        raise RuntimeError("This lab only runs on the local emulator")
    if any(k.startswith("AWS_ENDPOINT_URL_") for k in os.environ):
        raise RuntimeError("Per-service endpoints are set")
    c = {s: boto3.client(s, region_name=REGION, endpoint_url=endpoint)
         for s in ("sts", "s3", "iam", "codepipeline")}
    if c["sts"].get_caller_identity()["Account"] != ACCOUNT:
        raise RuntimeError("Not the emulator account")
    return c


def error(e):
    return {"code": e.response["Error"]["Code"], "message": e.response["Error"]["Message"]}


class Lab:
    def __init__(self, mode, clients):
        self.mode, self.c, self.cp = mode, clients, clients["codepipeline"]
        tag = f"{mode.lower()}-{os.urandom(3).hex()}"
        self.name, self.src, self.dst, self.art = f"p-{tag}", f"src-{tag}", f"dst-{tag}", f"art-{tag}"
        for b in (self.src, self.dst, self.art):
            clients["s3"].create_bucket(Bucket=b, CreateBucketConfiguration={"LocationConstraint": REGION})
        clients["s3"].put_bucket_versioning(Bucket=self.src, VersioningConfiguration={"Status": "Enabled"})
        self.role = f"emulator-only-{tag}"
        clients["iam"].create_role(RoleName=self.role, AssumeRolePolicyDocument=json.dumps({
            "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "sts:AssumeRole",
                                                    "Principal": {"Service": "codepipeline.amazonaws.com"}}]}))
        clients["iam"].put_role_policy(RoleName=self.role, PolicyName="s3", PolicyDocument=json.dumps({
            "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}]}))
        self.versions = {}

    def definition(self, on_failure=None):
        def action(name, category, provider, **kw):
            return {"name": name, "actionTypeId": {"category": category, "owner": "AWS",
                                                   "provider": provider, "version": "1"}, **kw}
        deploy = {"name": "Deploy", "actions": [action(
            "Deploy", "Deploy", "S3", inputArtifacts=[{"name": "App"}],
            configuration={"BucketName": self.dst, "Extract": "true"})]}
        if on_failure:
            deploy["onFailure"] = {"result": on_failure}
        return {"name": self.name, "pipelineType": "V2", "executionMode": self.mode,
                "roleArn": f"arn:aws:iam::{ACCOUNT}:role/{self.role}",
                "artifactStore": {"type": "S3", "location": self.art},
                "stages": [
                    {"name": "Source", "actions": [action(
                        "Source", "Source", "S3", outputArtifacts=[{"name": "App"}],
                        configuration={"S3Bucket": self.src, "S3ObjectKey": "app.zip",
                                       "PollForSourceChanges": "false"})]},
                    {"name": "Approve", "actions": [action("Approve", "Approval", "Manual")]},
                    deploy]}

    def upload(self, version):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("version.txt", version)
        self.c["s3"].put_object(Bucket=self.src, Key="app.zip", Body=buf.getvalue())

    def create(self, version):
        """Creating a pipeline starts its first execution."""
        self.upload(version)
        self.cp.create_pipeline(pipeline=self.definition())
        ex = self.wait(lambda: self.executions())[0]["pipelineExecutionId"]
        self.versions[ex] = version
        return ex

    def start(self, version):
        self.upload(version)
        ex = self.cp.start_pipeline_execution(name=self.name)["pipelineExecutionId"]
        self.versions[ex] = version
        # The source must finish before the next upload, or both could pick up the newer file.
        self.wait(lambda: [a for a in self.actions(ex) if a["stageName"] == "Source" and a["status"] == "Succeeded"])
        return ex

    def executions(self):
        return self.cp.list_pipeline_executions(pipelineName=self.name)["pipelineExecutionSummaries"]

    def status(self, ex):
        return next(e["status"] for e in self.executions() if e["pipelineExecutionId"] == ex)

    def statuses(self):
        return {self.versions[e["pipelineExecutionId"]]: e["status"] for e in self.executions()
                if e["pipelineExecutionId"] in self.versions}

    def actions(self, ex):
        return self.cp.list_action_executions(
            pipelineName=self.name, filter={"pipelineExecutionId": ex})["actionExecutionDetails"]

    def deployed(self):
        try:
            return self.c["s3"].get_object(Bucket=self.dst, Key="version.txt")["Body"].read().decode()
        except ClientError as e:
            return error(e)["code"]

    @staticmethod
    def wait(check, seconds=40):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            got = check()
            if got:
                return got
            time.sleep(0.5)
        raise TimeoutError("state did not appear in time")


def open_approval(lab):
    """The approval that GetPipelineState shows: (execution ID, token), or None."""
    for stage in lab.cp.get_pipeline_state(name=lab.name)["stageStates"]:
        if stage["stageName"] == "Approve":
            for a in stage.get("actionStates", []):
                le = a.get("latestExecution", {})
                if le.get("status") == "InProgress" and "token" in le:
                    return stage.get("latestExecution", {}).get("pipelineExecutionId"), le["token"]
    return None


def approve(lab, token):
    lab.cp.put_approval_result(pipelineName=lab.name, stageName="Approve", actionName="Approve",
                               token=token, result={"summary": "lab", "status": "Approved"})


def overlap(mode):
    """v1 ships first. Then v2, v3 and v4 start while v2 is waiting for approval."""
    lab = Lab(mode, make_clients())
    v1 = lab.create("v1")
    ex, token = lab.wait(lambda: open_approval(lab))
    approve(lab, token)
    lab.wait(lambda: lab.status(v1) == "Succeeded")
    baseline = lab.deployed()
    for v in ("v2", "v3", "v4"):
        lab.start(v)
        time.sleep(3)
    waiting = lab.statuses()
    timeline = []
    for _ in range(5):
        try:
            ex, token = lab.wait(lambda: open_approval(lab), seconds=12)
        except TimeoutError:
            break
        version = lab.versions.get(ex, "unknown")
        approve(lab, token)
        lab.wait(lambda: lab.status(ex) != "InProgress")
        time.sleep(2)
        timeline.append({"approved": version, "deployed_after": lab.deployed()})
    row = {"mode": mode, "baseline": baseline, "while_v2_waits": waiting, "approvals": timeline,
           "final_statuses": lab.statuses(), "final_deployed": lab.deployed()}
    print(json.dumps(row), flush=True)
    return row


def parallel_out_of_order():
    """PARALLEL: save each approval token while its release is the newest, then approve newest first."""
    lab = Lab("PARALLEL", make_clients())
    v1 = lab.create("v1")
    _, token = lab.wait(lambda: open_approval(lab))
    approve(lab, token)
    lab.wait(lambda: lab.status(v1) == "Succeeded")
    tokens = {}
    for v in ("v2", "v3"):
        ex = lab.start(v)
        tokens[v] = (ex, lab.wait(lambda: (open_approval(lab) or (None,))[0] == ex and open_approval(lab))[1])
    timeline = []
    for v in ("v3", "v2"):
        ex, token = tokens[v]
        approve(lab, token)
        lab.wait(lambda: lab.status(ex) != "InProgress")
        time.sleep(2)
        timeline.append({"approved": v, "deployed_after": lab.deployed()})
    print(json.dumps({"test": "PARALLEL, newest approved first", "distinct_tokens": len({t for _, t in tokens.values()}),
                      "approvals": timeline, "final_statuses": lab.statuses(),
                      "final_deployed": lab.deployed()}), flush=True)


def ship(lab, version):
    ex = lab.start(version)
    _, token = lab.wait(lambda: (open_approval(lab) or (None,))[0] == ex and open_approval(lab))
    approve(lab, token)
    lab.wait(lambda: lab.status(ex) == "Succeeded")
    return ex


def try_rollback(lab, target):
    """Try RollbackStage on Deploy and report what it did."""
    try:
        new = lab.cp.rollback_stage(pipelineName=lab.name, stageName="Deploy",
                                    targetPipelineExecutionId=target)["pipelineExecutionId"]
    except ClientError as e:
        return {"accepted": False, **error(e), "deployed": lab.deployed()}
    lab.versions[new] = f"rollback to {lab.versions.get(target, '?')}"
    lab.wait(lambda: lab.status(new) != "InProgress")
    time.sleep(2)
    return {"accepted": True, "status": lab.status(new), "deployed": lab.deployed(), "id": new}


def rollback(mode):
    """Ship v1 and v2, roll back to v1, then try rolling back to that rollback."""
    lab = Lab(mode, make_clients())
    v1 = lab.create("v1")
    _, token = lab.wait(lambda: open_approval(lab))
    approve(lab, token)
    lab.wait(lambda: lab.status(v1) == "Succeeded")
    ship(lab, "v2")
    first = try_rollback(lab, v1)
    again = try_rollback(lab, first["id"]) if first.get("id") else None
    for r in (first, again):
        if r:
            r.pop("id", None)
    print(json.dumps({"test": "rollback", "mode": mode, "to_v1": first, "to_the_rollback": again}), flush=True)


def rollback_after_edit(edit):
    """Ship v1 and v2, edit the pipeline, then roll back. Ship v3 and v4 and try again."""
    lab = Lab("QUEUED", make_clients())
    v1 = lab.create("v1")
    _, token = lab.wait(lambda: open_approval(lab))
    approve(lab, token)
    lab.wait(lambda: lab.status(v1) == "Succeeded")
    ship(lab, "v2")
    p = lab.cp.get_pipeline(name=lab.name)["pipeline"]
    before = p["version"]
    if edit == "add a variable":
        p["variables"] = [{"name": "NOTE", "defaultValue": "x"}]
    elif edit == "change the mode to SUPERSEDED":
        p["executionMode"] = "SUPERSEDED"
    elif edit == "rename the source action":
        p["stages"][0]["actions"][0]["name"] = "SourceRenamed"
    after = lab.cp.update_pipeline(pipeline=p)["pipeline"]["version"]
    old = try_rollback(lab, v1)
    # With no change, stop here: that's the control.
    recovered = None
    if edit != "no change":
        v3 = ship(lab, "v3")
        ship(lab, "v4")
        recovered = try_rollback(lab, v3)
    for r in (old, recovered):
        if r:
            r.pop("id", None)
    print(json.dumps({"test": "rollback after edit", "edit": edit, "pipeline_version": [before, after],
                      "to_v1_from_before_edit": old, "after_shipping_v3_and_v4_back_to_v3": recovered}), flush=True)


def parallel_rollback_settings():
    """Does create accept a PARALLEL pipeline with automatic rollback?"""
    for mode in ("QUEUED", "PARALLEL"):
        lab = Lab(mode, make_clients())
        lab.upload("v1")
        try:
            lab.cp.create_pipeline(pipeline=lab.definition(on_failure="ROLLBACK"))
            result = {"accepted": True}
        except ClientError as e:
            result = {"accepted": False, **error(e)}
        print(json.dumps({"test": "create with onFailure=ROLLBACK", "mode": mode, **result}), flush=True)


def probe():
    for mode in ("QUEUED", "PARALLEL"):
        lab = Lab(mode, make_clients())
        ex = lab.create("v1")
        time.sleep(6)
        print(mode, lab.statuses())
        for a in lab.actions(ex):
            print("  action", a["stageName"], a["status"], json.dumps(a.get("output", {}).get("executionResult", {}))[:200].replace(ex, "<EX>"))
        state = lab.cp.get_pipeline_state(name=lab.name)
        for s in state["stageStates"]:
            for a in s.get("actionStates", []):
                le = a.get("latestExecution", {})
                print("  state", s["stageName"], le.get("status"), "token" if "token" in le else "no token",
                      "| inbound", len(s.get("inboundExecutions", [])))


if __name__ == "__main__":
    if sys.argv[1] == "probe":
        probe()
    elif sys.argv[1] == "all":
        for m in ("SUPERSEDED", "QUEUED", "PARALLEL"):
            overlap(m)
        parallel_out_of_order()
        for m in ("SUPERSEDED", "QUEUED", "PARALLEL"):
            rollback(m)
        for e in ("no change", "add a variable", "rename the source action", "change the mode to SUPERSEDED"):
            rollback_after_edit(e)
        parallel_rollback_settings()
    else:
        sys.exit("use: probe or all")
