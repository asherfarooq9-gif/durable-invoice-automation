-- Local and CI demo only: fake passwords for the two service roles. The migrations grant their rights.
-- In production, create these two roles with secrets from your own secret store before migrating.
CREATE ROLE invoiceflow_app LOGIN PASSWORD 'dev-only';
CREATE ROLE invoiceflow_provider LOGIN PASSWORD 'dev-only';
