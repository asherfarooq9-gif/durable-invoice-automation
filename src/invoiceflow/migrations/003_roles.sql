-- The owner runs these files. The services use roles that can do only their own work.
-- A role belongs to the whole server, so it may exist already, with a login and password set by the operator.
DO $$
DECLARE wanted text;
BEGIN
    FOREACH wanted IN ARRAY ARRAY['invoiceflow_app', 'invoiceflow_provider'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = wanted) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', wanted);
        END IF;
    END LOOP;
END $$;

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO invoiceflow_app;
GRANT SELECT ON vendors, purchase_orders, closed_periods TO invoiceflow_app;
GRANT UPDATE (reserved_minor) ON purchase_orders TO invoiceflow_app;
GRANT SELECT, INSERT, UPDATE ON invoices TO invoiceflow_app;
GRANT SELECT, INSERT ON po_reservations TO invoiceflow_app;
GRANT UPDATE (released) ON po_reservations TO invoiceflow_app;
-- Append-only: no UPDATE, DELETE or TRUNCATE, and only an owner can disable a trigger.
GRANT SELECT, INSERT ON audit_log, ledger_journals, notifications, auto_approvals TO invoiceflow_app;

GRANT USAGE ON SCHEMA fake_provider TO invoiceflow_provider;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA fake_provider TO invoiceflow_provider;
