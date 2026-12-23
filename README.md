# durable-invoice-automation

Paying a supplier invoice takes many steps, and waiting for approval can take days. If a server crashes halfway, a simple script either forgets the invoice or pays it twice.

This project runs that process so that neither happens. It uses Temporal, FastAPI and PostgreSQL.

**All invoices, vendors and approvals here are synthetic, and the payment provider is a fake one in this repo. No real money or company is involved.**

## Measured result

CI starts the full stack, sends in a batch of invoices and keeps killing the workers with `SIGKILL`. Then it compares the invoices, the ledger and the provider's own records.

| Measure | Result |
| --- | --- |
| Invoices processed | 300 |
| Workers killed | 54 |
| Times all three workers were down together | 9 |
| Steps cut off and run again | 71 |
| Payments the provider was asked for more than once | 34 |
| **Lost invoices** | **0** |
| **Double payments** | **0** |
| Ledger total and provider total (EUR) | 246,610.58 and 246,610.58 |
| Control without a stable key: paid more than once | 6 of 100 |

The last row is the control. It uses the same faulty provider and the same kind of retries, but sends a new key on every attempt.

The numbers come from [`reports/chaos.json`](reports/chaos.json), written by [this CI run](https://github.com/asherfarooq9-gif/durable-invoice-automation/actions/runs/51427301696) with:

```bash
uv run python scripts/chaos.py --output chaos.json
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
uv run python scripts/chaos.py --invoices 100 --min-kills 5
```

- API docs: <http://localhost:8000/docs>. The demo keys are `dev-sam` (submitter), `dev-dana` (submitter and approver), `dev-ann` (approver) and `dev-max` (manager).
- Temporal UI, showing every step of every invoice: <http://localhost:8233>
- Stop and delete the demo data: `docker compose down -v`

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
| The submitter tries to approve | Refused by the API and again by the workflow |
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
- Only workers are killed, and the kills are random rather than aimed at every possible moment. Crashes of PostgreSQL or Temporal are not tested.
- Temporal runs as its single-process development server. Real use needs a cluster or Temporal Cloud.
- No double payment depends on the provider honouring idempotency keys. This one does by design, and a real one must be checked.
- The parser reads one simple text format. An LLM or OCR service could replace it through the `Extractor` interface in [`extraction.py`](src/invoiceflow/extraction.py), but none is included.
- Invoice text is stored unencrypted in Temporal's history.
- The audit log blocks changes with a trigger. A database administrator could remove the trigger.
- There is no rate limiting and no TLS. Both are left to a gateway in front of the API.
- Notifications are database rows, not emails.

[`docs/INTERVIEW.md`](docs/INTERVIEW.md) explains the design in question-and-answer form. MIT licence.
