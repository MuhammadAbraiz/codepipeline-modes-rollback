"""REAL AWS. Account checks, cleanup and leftover checks. Separate from lab.py, which only runs on the emulator."""
import os
import re

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

REGION, PREFIX, PROJECT = "us-west-2", "cp-modes-", "codepipeline-modes-rollback"
SERVICES = ("sts", "s3", "codepipeline", "cloudformation", "iam", "logs")


def run_name():
    run_id = os.environ.get("RUN_ID", "")
    if not re.fullmatch(r"[0-9a-f]{12}", run_id):
        raise RuntimeError("Set RUN_ID to 12 hex characters")
    return PREFIX + run_id


def make_clients():
    if os.environ.get("CONFIRM_REAL_AWS") != "yes":
        raise RuntimeError("Real AWS costs money. Set CONFIRM_REAL_AWS=yes to continue")
    expected = os.environ.get("EXPECTED_ACCOUNT_ID", "")
    if not re.fullmatch(r"\d{12}", expected):
        raise RuntimeError("Set EXPECTED_ACCOUNT_ID")
    if any(k.startswith("AWS_ENDPOINT_URL") for k in os.environ):
        raise RuntimeError("An AWS endpoint override is set")
    cfg = Config(retries={"mode": "standard", "total_max_attempts": 8}, ignore_configured_endpoint_urls=True)
    session = boto3.Session(region_name=REGION)
    c = {s: session.client(s, config=cfg) for s in SERVICES}
    if c["sts"].get_caller_identity()["Account"] != expected:
        raise RuntimeError("These credentials are for a different AWS account")
    return c


def mine(c, name):
    """This run's pipelines only. Names start with the run's own random ID."""
    pages = c["codepipeline"].get_paginator("list_pipelines").paginate()
    return [p["name"] for page in pages for p in page["pipelines"] if p["name"].startswith(name + "-")]


def empty_bucket(s3, bucket):
    try:
        for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
            for o in page.get("Versions", []) + page.get("DeleteMarkers", []):
                s3.delete_object(Bucket=bucket, Key=o["Key"], VersionId=o["VersionId"])
    except ClientError as e:
        if e.response["Error"]["Code"] != "NoSuchBucket":
            raise


def down(c, name):
    try:
        stack = c["cloudformation"].describe_stacks(StackName=name)["Stacks"][0]
    except ClientError as e:
        if "does not exist" not in e.response["Error"].get("Message", ""):
            raise
        stack = None
    if stack:
        tags = {t["Key"]: t["Value"] for t in stack.get("Tags", [])}
        if tags.get("project") != PROJECT or tags.get("run-id") != name.removeprefix(PREFIX):
            raise RuntimeError("This stack isn't from this run. Not deleting it.")
    for p in mine(c, name):
        c["codepipeline"].delete_pipeline(name=p)
    if stack:
        for r in c["cloudformation"].describe_stack_resources(StackName=name)["StackResources"]:
            if r["ResourceType"] == "AWS::S3::Bucket" and r.get("PhysicalResourceId") \
                    and r["ResourceStatus"] != "DELETE_COMPLETE":
                empty_bucket(c["s3"], r["PhysicalResourceId"])
        c["cloudformation"].delete_stack(StackName=name)
        c["cloudformation"].get_waiter("stack_delete_complete").wait(
            StackName=name, WaiterConfig={"Delay": 5, "MaxAttempts": 120})


def leftovers(c):
    def names(svc, op, key, field, **kw):
        return [x[field] for p in c[svc].get_paginator(op).paginate(**kw) for x in p.get(key, [])]
    checks = {
        "stacks": lambda: [s["StackName"] for p in c["cloudformation"].get_paginator("list_stacks").paginate()
                           for s in p["StackSummaries"] if s["StackStatus"] != "DELETE_COMPLETE"],
        "buckets": lambda: names("s3", "list_buckets", "Buckets", "Name"),
        "pipelines": lambda: names("codepipeline", "list_pipelines", "pipelines", "name"),
        "roles": lambda: names("iam", "list_roles", "Roles", "RoleName"),
        "log groups": lambda: names("logs", "describe_log_groups", "logGroups", "logGroupName"),
    }
    ok, report = True, {}
    for label, check in checks.items():
        try:
            found = [n for n in check() if PREFIX in n]
            report[label], ok = found or "none", ok and not found
        except (BotoCoreError, ClientError) as e:
            report[label], ok = f"CHECK FAILED ({type(e).__name__})", False
    return ok, report
