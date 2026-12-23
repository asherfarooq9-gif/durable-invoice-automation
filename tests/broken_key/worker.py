"""TEST ONLY. The real worker with one deliberate bug: a new payment key on every attempt.

CI runs the chaos check against this worker and expects it to fail.
If it passed, the check would be worthless.
"""

import sys
from uuid import uuid4

from invoiceflow import activities, main

activities.payment_key = lambda invoice_id: f"pay-{invoice_id}-{uuid4()}"
sys.argv = ["main", "worker"]
main.main()
