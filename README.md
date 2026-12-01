# CodePipeline execution modes and rollback

I tested overlapping releases, approvals and stage rollback in SUPERSEDED, QUEUED and PARALLEL mode. The pipeline is
S3 source -> manual approval -> S3 deploy. The tests read the deployed file to see which version is live.
**All releases in a pipeline deploy to one shared S3 target.** What happens with other deployment types may be different.

There are two separate programs:
- `awslab/` runs on **real AWS** (us-west-2).
- `lab.py` runs only on **AWS Emulator 1.0.826** and refuses any other endpoint or account.

## Results

`results/aws/aws-full-2`, `-3` and `-4` used the same code and gave identical results once IDs were removed. In `aws-full-1`, 11 of the 13
tests stopped because of a bug in the test code, so only its 2 `onFailure` results are valid. I fixed the bug before run 2.

| Test | Emulator | AWS docs | Real AWS (3 runs) |
|---|---|---|---|
| create PARALLEL with `onFailure=ROLLBACK` | accepted | not allowed | rejected |
| PARALLEL token in `GetPipelineState` | returned | not available | not returned |
| roll back to a rollback | worked | not allowed | rejected |
| manual stage rollback in PARALLEL | worked | not available | worked |

**Don't rely on the last row.** The docs say it isn't available. My runs used one Region and an S3 deploy action, on one day.

My runs had one S3 deploy action and no overlapping releases during the rollback. For the rejected rollback to a rollback, I tried
it as soon as the first rollback finished. I can't rule out timing as the cause of that exact error.

Each test waits for `Source` to succeed before it uploads the next ZIP. That's enough when one script does all the uploads. In a real pipeline
with other uploads or triggers, start the release with an `S3_OBJECT_VERSION_ID` source override. I haven't tested that. The results match
each execution ID to a version name, but don't include the S3 object version ID.

## Check the results offline

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest -q awslab/tests
.venv/bin/python -m awslab.summarize overlap results/aws/aws-full-{2,3,4}
.venv/bin/python -m awslab.summarize rollback results/aws/aws-full-{2,3,4}
```

The summary stops if a test failed or is missing, or if the runs used different code or gave different results.

## Run on real AWS

This costs money and creates a temporary IAM role, so use a test account.
Read `awslab/template.yaml` first. Set your own AWS credentials, then:

```bash
export CONFIRM_REAL_AWS=yes IAM_ROLES_APPROVED=yes OWNER_TAG=you
export EXPECTED_ACCOUNT_ID=your-12-digit-account-id RUN_ID=$(openssl rand -hex 6)
.venv/bin/python -m awslab.run my-smoke smoke
export RUN_ID=$(openssl rand -hex 6)
.venv/bin/python -m awslab.run my-run all
```

## Cost and cleanup

The offline checks and emulator runs don't create anything in a real AWS account. For a full AWS run, I estimated $0.16 to $0.30 with no
free minutes, plus a small S3 cost. **That's an estimate. I haven't checked the final bill**, so check current prices first.

Each AWS run deletes only its own pipelines and stack, then checks for leftovers. **If it's killed or prints `CLEANUP PROBLEM`, check the AWS
Console** for anything from that run (pipelines, stack, buckets and role), and delete only what's yours. `run.sh` stops the emulator
when it finishes.

## Run on the emulator

```bash
EMULATOR_ENV=/path/to/emulator-env.sh ./run.sh my-run all
python3 summarize.py overlap results/raw/my-run/output.txt
python3 summarize.py rollback results/raw/my-run/output.txt
```

`EMULATOR_ENV` is a file that sets `EMU_HOME`, `EMU_BIN`, `EMU_FILES`, `EMU_PORT`, `AWS_ENDPOINT_URL`, the Region and the emulator's
credentials. Saved emulator runs are the `.txt` files in `results/`. They use different test code from the AWS runs.

## Licence

[MIT](LICENSE), Abraiz Bashir.
