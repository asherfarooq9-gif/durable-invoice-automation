# durable-invoice-automation

Paying a supplier invoice takes many steps, and waiting for approval can take days. If a server crashes halfway, a simple script either forgets the invoice or pays it twice.

This project runs that process so that neither happens. It uses Temporal, FastAPI and PostgreSQL.

**All invoices, vendors and approvals here are synthetic, and the payment provider is a fake one in this repo. No real money or company is involved.**

## Status

**What I ran:**

- Lint, type check, unit tests, and workflow tests on Temporal's test server.
- The full stack in GitHub Actions: 300 invoices while workers were killed, then a second run, then a broken version that the check must catch.
- A check of dependencies for known security holes, and a scan for secrets.

**What I did not run:**

- No deployment. It has only run in GitHub Actions, on one machine.
- No crashes of PostgreSQL or Temporal. Only workers were killed.
- Temporal runs as its development server, not a cluster. No TLS and no rate limiting.

**What still needs real data or real keys:**

- A real payment provider, checked for how it handles repeated requests. The one here is fake.
- Real invoices and vendors. All of them here are made up.

## Measured result

CI starts the full stack, sends in a batch of invoices and keeps killing the workers with `SIGKILL`. Then it compares the invoices, the ledger and the provider's own records.

| Measure | Result |
| --- | --- |
| Invoices processed | 300 |
| Workers killed | 55 |
| Times all three workers were down together | 9 |
| Steps cut off and run again | 58 |
| Payments the provider was asked for more than once | 34 |
| **Lost invoices** | **0** |
| **Double payments** | **0** |
| Ledger total and provider total (EUR) | 246,610.58 and 246,610.58 |
| Control without a stable key: paid more than once | 8 of 100 |

The last row is a control: the script calls the same faulty provider directly and sends a new key on every attempt.

**Does the check notice a real bug?** CI repeats it with one line of the real worker broken, so that each payment attempt uses a new key ([`tests/broken_key`](tests/broken_key/worker.py)). The check must fail, and it does:

| Broken payment key | Result |
| --- | --- |
| Invoices processed | 150 |
| Workers killed | 27 |
| **Invoices paid more than once** | **14** |
| Verdict of the check | failed |

CI also runs the batch a second time on the same database, to show that a rerun works: 100 invoices, 19 kills, 0 lost, 0 paid twice.

The raw reports are [`chaos.json`](reports/chaos.json), [`chaos-broken-key.json`](reports/chaos-broken-key.json) and [`chaos-second-run.json`](reports/chaos-second-run.json), all written by [this CI run](https://github.com/asherfarooq9-gif/durable-invoice-automation/actions/runs/51436026292). The main one comes from:

```bash
uv run python scripts/chaos.py --seed 20261224 --output chaos.json
```

Kill timing is random, so another run gives slightly different counts. The job fails if any invoice is lost, paid twice or ends in the wrong state, or if no kill interrupted a running step.

## How it works

```mermaid
flowchart LR
    submitter([Submitter]) -->|invoice| api[FastAPI]
    approver([Approver]) -->|decision| api
    api -->|start or signal| temporal[(Temporal)]
    temporal <-->|steps| workers[Workers x3]
    workers --> db[(PostgreSQL:<br/>invoices, ledger, audit log)]
    workers -->|same key on every retry| provider[Fake payment provider]
    provider -.->|settlement list| reconcile[Reconciliation]
    db -.-> reconcile
```

```mermaid
flowchart LR
    receive --> extract --> validate --> match[match to order,<br/>reserve budget] --> risk[risk rules]
    risk -->|no flags| pay
    risk -->|flags| wait[wait for a person]
    wait -->|approved| recheck[re-check vendor] --> pay
    wait -->|rejected or no answer| close[release budget, close]
    pay --> ledger[post to ledger] --> notify
    pay -->|declined or unknown| void[void or refund] --> close
    ledger -->|period closed| void
```

## Quick start

You need Docker and [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d --build --wait api worker provider
uv sync
uv run python scripts/chaos.py --invoices 100 --min-kills 5   # writes chaos-report.json; can be repeated
```

- API docs: <http://localhost:8000/docs>. The demo keys are `dev-sam` (submitter), `dev-dana` (submitter and approver), `dev-ann` (approver) and `dev-max` (manager).
- Temporal UI, showing every step of every invoice: <http://localhost:8233>
- Stop and delete the demo data: `docker compose down -v`. Do this first if you started an older version, because the database roles are created only with a new volume.

Tests:

```bash
uv run pytest -m "not integration" --cov   # needs no Docker; uses a PostgreSQL bundled in a Python package
uv run pytest -m integration               # downloads Temporal's test server
```

## What fails, and what happens then

| Failure | Response |
| --- | --- |
| A worker dies during a step | Temporal notices within 10 seconds and gives the step to another worker |
| The provider is down or slow | The payment is retried with the same key, for up to 10 minutes |
| The payment worked but the reply was lost | The retry gets the first charge back |
| There is still no answer after 10 minutes | The key is voided: refunded if it was charged, blocked if it was not |
| The ledger refuses the posting | The payment is refunded and the budget released |
| Two copies arrive together | A unique index lets one through; the other is closed as a duplicate |
| Nobody decides | Reminder every 24 hours, escalation to a manager after 72, expiry after 72 more |
| The submitter tries to approve | Refused by the API and again by the step that records the decision |
| One vendor sends many small invoices | Above a total per vendor in any 24 hours (EUR 3,000 by default), a person must approve |
| A bug or invalid data in a step | No endless retry. Any payment is taken back and the invoice ends as `needs_attention` |
| That payment cannot be taken back | Also `needs_attention`. The invoice keeps its budget, and a second copy of it is refused |
| Temporal is down when an invoice is sent | The API answers 503; sending again with the same key is safe |

## Design decisions

| Decision | Rejected alternative | Why |
| --- | --- | --- |
| The API only starts a workflow; the workflow writes the database row | Write the row, then start the workflow | A crash between two writes loses the invoice |
| Temporal | A job queue plus a status column | Timers, retries and resuming would all be hand-written, and that is where these bugs live |
| One payment key per invoice | A new key per attempt | See the control result above |
| Rules run inside activities | Rules inside the workflow | Changing a rule must not break the replay of invoices already waiting |
| PostgreSQL decides duplicates and budget limits | Check first, then write | Two workers can both pass a check |
| `workflow.patched` for changes | Drain all invoices before each release | Approvals can stay open for six days. [`tests/test_replay.py`](tests/test_replay.py) replays recorded histories against the current code |
| Pay the bank account in the vendor table | Pay the account printed on the invoice | Changed bank details are a common invoice fraud; a difference is sent to a person |

## Limits

- Never deployed. It has run only in GitHub Actions, on one machine.
- Temporal must be reachable only from the API and the workers, with mTLS. The workflow trusts the name and roles inside a decision signal, so anyone who can reach Temporal can pose as a manager. The demo has no such protection.
- API keys must be long random strings (32 bytes or more). Only an unsalted SHA-256 is stored, so a short key could be guessed. The demo keys are short on purpose.
- The closed accounting period is checked after the payment, on purpose, to exercise the refund. A real system would check it before paying as well.
- The fake provider keeps its records in the same PostgreSQL server, in its own schema with its own role. They are separate records, but not a separate system.
- `needs_attention` has no screen or button. A person has to sort it out in the database and with the provider.
- If the database itself refuses the closing step, the workflow ends as Failed in Temporal. Reconciliation lists that invoice as unfinished, and it can be reset after a fix. A bug in the workflow code itself pauses the invoice until a fix is deployed.
- The daily limit adds up amounts without converting currencies. The demo stack raises it to EUR 100,000 so that a whole batch can pass, so the kill test does not cover this rule; unit tests do.
- Only workers are killed, and the kills are random rather than aimed at every possible moment. Crashes of PostgreSQL or Temporal are not tested.
- Temporal runs as its single-process development server. Real use needs a cluster or Temporal Cloud.
- No double payment depends on the provider honouring idempotency keys. This one does by design, and a real one must be checked.
- The parser reads one simple text format. An LLM or OCR service could replace it through the `Extractor` interface in [`extraction.py`](src/invoiceflow/extraction.py), but none is included.
- Invoice text is stored unencrypted in Temporal's history.
- The services can only read and append to the audit log and the ledger ([`003_roles.sql`](src/invoiceflow/migrations/003_roles.sql)). The database owner, used for migrations, could still change them.
- There is no rate limiting and no TLS. Both are left to a gateway in front of the API.
- Notifications are database rows, not emails.

[`docs/INTERVIEW.md`](docs/INTERVIEW.md) explains the design in question-and-answer form. MIT licence.
