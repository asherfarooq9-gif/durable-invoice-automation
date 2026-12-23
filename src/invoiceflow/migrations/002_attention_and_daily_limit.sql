ALTER TABLE invoices DROP CONSTRAINT invoices_status_check;
ALTER TABLE invoices ADD CONSTRAINT invoices_status_check CHECK (status IN (
    'received', 'awaiting_approval', 'paid', 'rejected', 'duplicate',
    'expired', 'payment_failed', 'refunded', 'cancelled', 'needs_attention'));

-- An invoice that needs attention keeps its claim: its money may be out, so no copy of it may be paid.
DROP INDEX invoices_one_live_copy;
CREATE UNIQUE INDEX invoices_one_live_copy ON invoices (fingerprint)
    WHERE status IN ('received', 'awaiting_approval', 'paid', 'needs_attention');

-- What each vendor was allowed without a person looking. Stops one large invoice being split into many small ones.
CREATE TABLE auto_approvals (
    invoice_id text PRIMARY KEY REFERENCES invoices,
    vendor_id text NOT NULL REFERENCES vendors,
    amount_minor bigint NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX auto_approvals_recent ON auto_approvals (vendor_id, approved_at);
