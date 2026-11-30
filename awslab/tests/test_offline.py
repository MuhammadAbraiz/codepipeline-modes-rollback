"""Offline tests. They use fakes and never call AWS."""
from pathlib import Path
from unittest import mock

import pytest

from awslab import common, run

NAME = "cp-modes-0123456789ab"
TEMPLATE = (Path(run.__file__).parent / "template.yaml").read_text()


@pytest.fixture(autouse=True)
def env(monkeypatch):
    for k in ("CONFIRM_REAL_AWS", "IAM_ROLES_APPROVED", "AWS_ENDPOINT_URL"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("RUN_ID", "0123456789ab")
    monkeypatch.setenv("OWNER_TAG", "test")
    monkeypatch.setenv("EXPECTED_ACCOUNT_ID", "111111111111")
    monkeypatch.setattr(common.boto3, "Session", mock.Mock(side_effect=AssertionError("tried to use AWS")))


def test_needs_role_approval():
    with pytest.raises(RuntimeError, match="IAM role"):
        run.main("x", "smoke")


def test_needs_aws_confirmation():
    with pytest.raises(RuntimeError, match="CONFIRM_REAL_AWS"):
        common.make_clients()


def test_wrong_account_stops(monkeypatch):
    monkeypatch.setenv("CONFIRM_REAL_AWS", "yes")
    client = mock.Mock()
    client.get_caller_identity.return_value = {"Account": "222222222222"}
    monkeypatch.setattr(common.boto3, "Session", mock.Mock(return_value=mock.Mock(client=lambda *a, **k: client)))
    with pytest.raises(RuntimeError, match="different AWS account"):
        common.make_clients()


def test_one_role_and_only_the_approved_actions():
    assert TEMPLATE.count("AWS::IAM::") == 1 and "ManagedPolicyArns" not in TEMPLATE
    import re
    policy = TEMPLATE[TEMPLATE.index("Policies:"):TEMPLATE.index("Outputs:")]
    assert set(re.findall(r"s3:[A-Za-z]+", policy)) == {
        "s3:GetBucketVersioning", "s3:GetBucketAcl", "s3:GetBucketLocation", "s3:GetObject", "s3:GetObjectVersion",
        "s3:GetObjectTagging", "s3:GetObjectVersionTagging", "s3:PutObject"}
    assert set(re.findall(r"\b(?:iam|sts|lambda|codebuild|logs|kms):\w+", policy)) == set()
    assert "PutObjectAcl" not in policy and 'Resource: "*"' not in policy


def test_only_this_runs_pipelines():
    cp = mock.Mock()
    cp.get_paginator.return_value.paginate.return_value = [{"pipelines": [
        {"name": NAME + "-smoke"}, {"name": "cp-modes-ffffffffffff-smoke"}, {"name": "someone-else"}]}]
    assert common.mine({"codepipeline": cp}, NAME) == [NAME + "-smoke"]


def test_never_deletes_another_runs_stack_or_any_pipeline():
    c = {s: mock.Mock() for s in common.SERVICES}
    c["cloudformation"].describe_stacks.return_value = {"Stacks": [{"Tags": [
        {"Key": "project", "Value": common.PROJECT}, {"Key": "run-id", "Value": "ffffffffffff"}]}]}
    with pytest.raises(RuntimeError, match="isn't from this run"):
        common.down(c, NAME)
    c["cloudformation"].delete_stack.assert_not_called()
    c["codepipeline"].delete_pipeline.assert_not_called()


@pytest.mark.parametrize("clear_after,expected", [(True, 0), (False, 1)])
def test_leftovers_fail_the_run(monkeypatch, tmp_path, clear_after, expected):
    monkeypatch.setenv("IAM_ROLES_APPROVED", "yes")
    monkeypatch.setattr(run, "OUT", tmp_path)
    monkeypatch.setattr(run, "make_clients", lambda: {})
    monkeypatch.setattr(run, "work", lambda *a: 0)
    monkeypatch.setattr(run.signal, "signal", lambda *a: None)
    monkeypatch.setattr(run, "down", lambda *a: None)
    monkeypatch.setattr(run, "leftovers", mock.Mock(side_effect=[(True, {}), (clear_after, {})]))
    assert run.main("r", "smoke") == expected


def test_parallel_uses_the_action_execution_id():
    p = run.Pipe({"codepipeline": mock.Mock()}, NAME, "role", "PARALLEL", "x")
    p.actions = lambda ex: [{"stageName": "Approve", "status": "InProgress",
                             "output": {"executionResult": {"externalExecutionId": "id-1"}}}]
    p.state_approval = mock.Mock(side_effect=AssertionError("must not use GetPipelineState"))
    assert p.token_for("ex") == "id-1"


@pytest.mark.parametrize("code,raises", [("PipelineExecutionNotFoundException", False), ("AccessDeniedException", True)])
def test_only_a_not_found_yet_error_means_no_actions_yet(code, raises):
    from botocore.exceptions import ClientError
    cp = mock.Mock()
    pages = mock.MagicMock()
    pages.__iter__.side_effect = ClientError({"Error": {"Code": code}}, "ListActionExecutions")
    cp.get_paginator.return_value.paginate.return_value = pages
    p = run.Pipe({"codepipeline": cp}, NAME, "role", "QUEUED", "x")
    if raises:
        with pytest.raises(ClientError):
            p.actions("ex")
    else:
        assert p.actions("ex") == []


def test_summary_refuses_failed_incomplete_or_different_runs(tmp_path):
    import json
    from awslab import summarize

    def write(name, rows, code="a"):
        d = tmp_path / name
        d.mkdir()
        (d / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        (d / "code-hashes.json").write_text(code)
        return d
    good = [{"test": t, "result": {"x": 1}} for t in run.TESTS]
    ok = write("ok", good)
    assert len(summarize.combine([ok])) == 13
    with pytest.raises(SystemExit, match="failed"):
        summarize.combine([write("bad", good[:-1] + [{"test": good[-1]["test"], "error": "x"}])])
    with pytest.raises(SystemExit, match="complete"):
        summarize.combine([write("short", good[:-1])])
    with pytest.raises(SystemExit, match="different code"):
        summarize.combine([ok, write("code", good, code="b")])
    with pytest.raises(SystemExit, match="different results"):
        summarize.combine([ok, write("diff", [{**good[0], "result": {"x": 2}}] + good[1:])])
