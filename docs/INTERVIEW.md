# Ten likely interview questions

**1. What problem does this solve?**
Paying an invoice takes many steps and sometimes days of waiting. If a server dies halfway, a simple script either forgets the invoice or pays it again. Here Temporal records each finished step, so another worker continues from that point. The whole process is in `src/invoiceflow/workflow.py`.

**2. How do you stop a double payment?**
Every attempt to pay an invoice sends the same key, `pay-<invoice id>` (`payment_key` in `src/invoiceflow/activities.py`). The provider stores one charge per key, enforced by a unique index. A retry gets the first charge back. The chaos job also runs the same provider with a new key per attempt and counts the double payments that causes.

**3. Is that "exactly once"?**
No. A step can run more than once; its effect happens once. Temporal retries steps, so each one is written to be safe to repeat. If the provider did not support idempotency keys, this design could not promise it.

**4. What if the payment worked but the reply was lost?**
The client raises `PaymentUncertain` (`src/invoiceflow/payments.py`) and Temporal tries again with the same key. If there is still no answer after 10 minutes, the workflow does not guess. It voids the key: the provider refunds the charge if there was one, and blocks the key if there was not. See `_undo` in `workflow.py` and `_void` in `provider.py`.

**5. What is a saga, and where is yours?**
A database can undo its own transaction, but it cannot undo a payment at another company. A saga runs an opposite step instead. Here a payment is refunded, then the purchase-order budget is released, when the ledger refuses the posting. The test is `test_payment_is_refunded_when_the_ledger_period_is_closed` in `tests/integration/test_workflow.py`.

**6. Why does the API not write the invoice to the database?**
Writing to the database and then starting the workflow leaves a gap: a crash in between loses the invoice. The API makes one call, to Temporal, and the workflow's first step writes the row. See `start_invoice` in `src/invoiceflow/api.py`.

**7. How is separation of duties enforced?**
`decision_refusal` in `src/invoiceflow/rules.py` refuses the person who submitted the invoice. The API uses it to answer 403 straight away. The workflow checks again, because someone could signal Temporal without going through the API.

**8. How do you change a workflow while invoices are waiting in it?**
Temporal replays old history through the new code, and an extra step would not match. `workflow.patched` keeps old invoices on the old path. `tests/test_replay.py` replays histories recorded before and after a real change, and one test shows that the same change without the guard fails.

**9. What if two copies of an invoice arrive at the same moment?**
A check in Python could pass for both. A partial unique index in `src/invoiceflow/migrations/001_init.sql` lets only one live copy exist, so PostgreSQL picks the winner. `test_only_one_of_many_simultaneous_copies_wins` runs eight at once.

**10. What would you change before real use?**
Run a proper Temporal cluster, encrypt the workflow data (it holds invoice text), replace API keys with single sign-on, give the service a database role that cannot drop the audit trigger, and connect a real provider's sandbox. The README lists the limits.
