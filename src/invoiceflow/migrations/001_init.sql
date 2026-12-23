CREATE TABLE vendors (
    vendor_id text PRIMARY KEY,
    name text NOT NULL,
    iban text NOT NULL,
    active boolean NOT NULL,
    onboarded_on date NOT NULL
);

CREATE TABLE purchase_orders (
    po_number text PRIMARY KEY,
    vendor_id text NOT NULL REFERENCES vendors,
    currency text NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    reserved_minor bigint NOT NULL DEFAULT 0,
    CONSTRAINT po_not_overspent CHECK (reserved_minor BETWEEN 0 AND amount_minor)
);
CREATE INDEX purchase_orders_vendor ON purchase_orders (vendor_id);

CREATE TABLE invoices (
    invoice_id text PRIMARY KEY,
    submitted_by text NOT NULL,
    document text NOT NULL,
    status text NOT NULL DEFAULT 'received' CHECK (status IN (
        'received', 'awaiting_approval', 'paid', 'rejected', 'duplicate',
        'expired', 'payment_failed', 'refunded', 'cancelled')),
    reason text,
    needs_role text,
    vendor_id text,
    invoice_number text,
    invoice_date date,
    po_number text,
    currency text,
    total_minor bigint,
    fingerprint text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
-- The database, not the application, decides which of two identical invoices wins.
-- A closed, unpaid invoice gives up its claim so a corrected copy can be sent again.
CREATE UNIQUE INDEX invoices_one_live_copy ON invoices (fingerprint)
    WHERE status IN ('received', 'awaiting_approval', 'paid');
CREATE INDEX invoices_by_status ON invoices (status, invoice_id);
CREATE INDEX invoices_similar ON invoices (vendor_id, total_minor, invoice_date);

-- One row per invoice. A released row stays behind as a tombstone, so a late retry cannot reserve again.
CREATE TABLE po_reservations (
    invoice_id text PRIMARY KEY REFERENCES invoices,
    po_number text REFERENCES purchase_orders,
    amount_minor bigint NOT NULL,
    released boolean NOT NULL DEFAULT false
);
CREATE INDEX po_reservations_po ON po_reservations (po_number);

CREATE TABLE closed_periods (period text PRIMARY KEY CHECK (period ~ '^\d{4}-\d{2}$'));

-- Each journal is one row holding both sides, so it balances by construction.
CREATE TABLE ledger_journals (
    journal_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    invoice_id text NOT NULL UNIQUE REFERENCES invoices,
    charge_id text NOT NULL UNIQUE,
    period text NOT NULL,
    debit_account text NOT NULL,
    credit_account text NOT NULL CHECK (credit_account <> debit_account),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE notifications (
    invoice_id text NOT NULL REFERENCES invoices,
    kind text NOT NULL,
    recipient text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (invoice_id, kind)
);

CREATE TABLE audit_log (
    audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    invoice_id text NOT NULL REFERENCES invoices,
    event_key text NOT NULL,
    actor text NOT NULL,
    detail jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (invoice_id, event_key)
);

CREATE FUNCTION refuse_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = 'insufficient_privilege';
END $$;
CREATE TRIGGER audit_log_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_change();
CREATE TRIGGER ledger_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON ledger_journals
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_change();

-- Belongs to the fake payment provider. Nothing in the invoice service reads this schema.
CREATE SCHEMA fake_provider;
CREATE TABLE fake_provider.attempts (
    idempotency_key text PRIMARY KEY,
    attempts int NOT NULL
);
CREATE TABLE fake_provider.charges (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    charge_id text NOT NULL UNIQUE,
    idempotency_key text NOT NULL UNIQUE,
    reference text,
    amount_minor bigint NOT NULL,
    currency text NOT NULL,
    state text NOT NULL CHECK (state IN ('captured', 'refunded', 'voided')),
    requests int NOT NULL DEFAULT 1
);
