# CodePipeline execution modes and rollback, on AWS Emulator

Tests overlapping releases and stage rollback in SUPERSEDED, QUEUED and PARALLEL mode.
The pipeline is S3 source -> manual approval -> S3 deploy. The tests read the deployed file back to see which version is live.

**These are AWS Emulator 1.0.826 results, not real AWS results.** The emulator disagrees with AWS's docs in four places:

| Test | Emulator | AWS docs |
|---|---|---|
| stage rollback in PARALLEL mode | works | not available |
| create PARALLEL with `onFailure=ROLLBACK` | accepted | can't be added |
| PARALLEL approval token from `GetPipelineState` | returned | not available; use `externalExecutionId` from `ListActionExecutions` |
| roll back to a rollback | works | not allowed |

The PARALLEL approval code won't work unchanged on AWS.

## Run it

You need Python 3.12 and AWS Emulator 1.0.826.

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
EMULATOR_ENV=/path/to/emulator-env.sh ./run.sh my-run all
python3 summarize.py overlap results/raw/my-run/output.txt
python3 summarize.py rollback results/raw/my-run/output.txt
```

`EMULATOR_ENV` is a file that sets `EMU_HOME`, `EMU_BIN`, `EMU_FILES`, `EMU_PORT`, `AWS_ENDPOINT_URL`, the Region and the emulator's
credentials. Each run starts an empty emulator and stops it at the end. The code refuses any endpoint except `127.0.0.1`
and any account except the emulator's. The IAM role it makes exists only in the emulator.

`results/` has four runs of the same code, with execution IDs removed. Their results are identical apart from random pipeline names.

MIT licence.
