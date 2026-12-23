# Twelve likely interview questions

**1. What problem does this solve?**
Paying an invoice takes many steps and sometimes days of waiting. If a server dies halfway, a simple script either forgets the invoice or pays it again. Here Temporal records each finished step, so another worker continues from that point. The whole process is in `src/invoiceflow/workflow.py`.

**2. How do you stop a double payment?**
Every attempt to pay an invoice sends the same key, `pay-<invoice id>` (`payment_key` in `src/invoiceflow/activities.py`). The provider stores one charge per key, enforced by a unique index. A retry gets the first charge back. To show that this key is what does the work, CI also runs the real worker with a random key per attempt (`tests/broken_key`), and the same check then fails with double payments.

**3. Is that "exactly once"?**
No. A step can run more than once; its effect happens once. Temporal retries steps, so each one is written to be safe to repeat. If the provider did not support idempotency keys, this design could not promise it.

**4. What if the payment worked but the reply was lost?**
The client raises `PaymentUncertain` (`src/invoiceflow/payments.py`) and Temporal tries again with the same key. If there is still no answer after 10 minutes, the workflow does not guess. It voids the key: the provider refunds the charge if there was one, and blocks the key if there was not. See `_undo` in `workflow.py` and `_void` in `provider.py`.

**5. What is a saga, and where is yours?**
A database can undo its own transaction, but it cannot undo a payment at another company. A saga runs an opposite step instead. Here a payment is refunded, then the purchase-order budget is released, when the ledger refuses the posting. The test is `test_payment_is_refunded_when_the_ledger_period_is_closed` in `tests/integration/test_workflow.py`.

**6. Why does the API not write the invoice to the database?**
Writing to the database and then starting the workflow leaves a gap: a crash in between loses the invoice. The API makes one call, to Temporal, and the workflow's first step writes the row. See `start_invoice` in `src/invoiceflow/api.py`.

**7. How is separation of duties enforced?**
`decision_refusal` in `src/invoiceflow/rules.py` refuses the person who submitted the invoice. The API uses it to answer 403 straight away. The `apply_decision` activity checks again, because a signal could reach Temporal without going through the API. That second check still trusts the name in the signal, so access to Temporal itself must be restricted.

**8. How do you change a workflow while invoices are waiting in it?**
Temporal replays old history through the new code, and an extra step would not match. `workflow.patched` keeps old invoices on the old path. There are two real examples: the vendor re-check (v2), and moving the approval rule from the workflow into an activity (v3). `tests/test_replay.py` replays histories from all three versions, and one test shows that the changes fail without the guard.

**9. What if two copies of an invoice arrive at the same moment?**
A check in Python could pass for both. A partial unique index (now in `src/invoiceflow/migrations/002_attention_and_daily_limit.sql`) lets only one live copy exist, so PostgreSQL picks the winner. `test_only_one_of_many_simultaneous_copies_wins` runs eight at once.

**10. Which errors do you retry?**
Outages are retried; bugs and invalid data are not, because the same input fails the same way each time. `src/invoiceflow/errors.py` makes that choice in one place for every activity. The workflow then takes back any payment and closes the invoice as `needs_attention`, so a person can see it.

**11. Could someone avoid approval by splitting a large invoice?**
Each part would be under the single-invoice limit, so there is also a total per vendor for any 24 hours. `auto_approve` in `src/invoiceflow/store.py` takes a lock per vendor, so two workers cannot both use the last of it. `test_parallel_auto_approvals_never_pass_the_daily_limit` runs twelve at once.

**12. What would you change before real use?**
Run a proper Temporal cluster with mTLS, encrypt the workflow data (it holds invoice text), replace API keys with single sign-on, add a screen for invoices that need attention, and connect a real provider's sandbox. The README lists the limits.
