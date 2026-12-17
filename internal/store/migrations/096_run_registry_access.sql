-- 096_run_registry_access.sql — a Run's registry grant: the canonical
-- registry.access it was submitted with, the integration principal that
-- submitted it (tenant and service account, never changed), and a
-- revision later re-scopes bump. NULL access: a legacy Run with no grant.
-- No credential is stored here or anywhere.

ALTER TABLE runs
  ADD COLUMN registry_access jsonb,
  ADD COLUMN registry_access_revision int NOT NULL DEFAULT 0,
  -- Always tenant_id (checked below); kept to record the submitter's tenant explicitly.
  ADD COLUMN registry_tenant_id text,
  ADD COLUMN registry_service_account_id text;

-- NOT VALID: existing rows have NULLs and 0, which pass; skipping the
-- scan keeps the lock on runs short.
ALTER TABLE runs
  ADD CONSTRAINT runs_registry_revision CHECK (registry_access_revision >= 0) NOT VALID,
  ADD CONSTRAINT runs_registry_principal CHECK (
    (registry_access IS NULL AND registry_tenant_id IS NULL AND registry_service_account_id IS NULL)
    OR (registry_access IS NOT NULL AND registry_tenant_id = tenant_id AND registry_service_account_id IS NOT NULL)) NOT VALID;
