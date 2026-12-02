-- Apply through the connected Supabase migration tool before releasing the API.
-- Percentages use percentage points (50 = 50%), with six decimal places.
CREATE SCHEMA IF NOT EXISTS agm_accounting;
REVOKE ALL ON SCHEMA agm_accounting FROM PUBLIC, anon, authenticated;

CREATE FUNCTION agm_accounting.valid_override_allocations(value jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog AS $$
DECLARE item record; total numeric := 0; names text[] := ARRAY[]::text[];
BEGIN
  IF jsonb_typeof(value) IS DISTINCT FROM 'object' OR value = '{}'::jsonb THEN RETURN false; END IF;
  FOR item IN SELECT * FROM jsonb_each(value) LOOP
    IF item.key <> btrim(item.key) OR length(item.key) NOT BETWEEN 1 AND 120
       OR lower(item.key) = ANY(names) OR jsonb_typeof(item.value) <> 'number' THEN RETURN false; END IF;
    IF item.value::numeric < 0 OR item.value::numeric > 100
       OR item.value::numeric <> round(item.value::numeric, 6) THEN RETURN false; END IF;
    names := array_append(names, lower(item.key));
    total := total + item.value::numeric;
  END LOOP;
  RETURN total = 100;
END $$;

CREATE TABLE public.management_commission_overrides (
  account text PRIMARY KEY CHECK (account ~ '^[A-Z][A-Z0-9]{1,31}$'),
  advisor text NOT NULL CHECK (advisor = btrim(advisor) AND length(advisor) BETWEEN 1 AND 120),
  allocations jsonb NOT NULL CHECK (agm_accounting.valid_override_allocations(allocations)),
  version integer NOT NULL CHECK (version > 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  updated_by uuid REFERENCES public."user"(id),
  updated_by_email text NOT NULL
);

CREATE TABLE public.management_commission_override_history (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  account text NOT NULL REFERENCES public.management_commission_overrides(account),
  version integer NOT NULL,
  action text NOT NULL CHECK (action IN ('import', 'create', 'update')),
  old_values jsonb,
  new_values jsonb NOT NULL,
  actor_id uuid REFERENCES public."user"(id),
  actor_email text NOT NULL,
  changed_at timestamptz NOT NULL DEFAULT now(),
  reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 1000),
  source text
);
CREATE UNIQUE INDEX management_commission_override_history_account_version
  ON public.management_commission_override_history(account, version);

ALTER TABLE public.management_commission_overrides ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.management_commission_override_history ENABLE ROW LEVEL SECURITY;
-- AGM uses its authenticated Flask API and a server-only database connection.
-- No raw table, snapshot or history is exposed to browser/Data API roles.
REVOKE ALL ON public.management_commission_overrides FROM PUBLIC, anon, authenticated, service_role;
REVOKE ALL ON public.management_commission_override_history FROM PUBLIC, anon, authenticated, service_role;

CREATE FUNCTION agm_accounting.prepare_override_change()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE actor uuid; email text; import_source text;
BEGIN
  IF TG_OP = 'DELETE' THEN RAISE EXCEPTION 'Overrides cannot be deleted'; END IF;
  import_source := nullif(current_setting('agm.override_import_source', true), '');
  IF TG_OP = 'INSERT' AND current_user = 'postgres' AND import_source IS NOT NULL THEN
    actor := NULL;
    email := 'Initial Excel import';
  ELSE
    actor := nullif(current_setting('agm.override_actor_id', true), '')::uuid;
    SELECT u.email INTO email FROM public."user" u
      WHERE u.id = actor AND lower(u.email) = 'cr@agmtechnology.com';
    IF email IS NULL THEN RAISE EXCEPTION 'Only Cris can maintain overrides' USING ERRCODE = '42501'; END IF;
  END IF;
  IF length(btrim(coalesce(current_setting('agm.override_reason', true), ''))) NOT BETWEEN 1 AND 1000 THEN
    RAISE EXCEPTION 'A change reason is required';
  END IF;
  IF TG_OP = 'UPDATE' THEN
    IF NEW.account <> OLD.account THEN RAISE EXCEPTION 'Account cannot be changed'; END IF;
    NEW.version := OLD.version + 1;
    NEW.created_at := OLD.created_at;
  ELSE
    NEW.version := 1;
    NEW.created_at := statement_timestamp();
  END IF;
  NEW.updated_at := statement_timestamp();
  NEW.updated_by := actor;
  NEW.updated_by_email := email;
  RETURN NEW;
END $$;

CREATE FUNCTION agm_accounting.record_override_change()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE previous jsonb; import_source text;
BEGIN
  IF TG_OP = 'UPDATE' THEN
    previous := jsonb_build_object('advisor', OLD.advisor, 'allocations', OLD.allocations);
  END IF;
  import_source := nullif(current_setting('agm.override_import_source', true), '');
  INSERT INTO public.management_commission_override_history
    (account, version, action, old_values, new_values, actor_id, actor_email, changed_at, reason, source)
  VALUES (NEW.account, NEW.version,
    CASE WHEN TG_OP = 'UPDATE' THEN 'update' WHEN import_source IS NOT NULL THEN 'import' ELSE 'create' END,
    previous, jsonb_build_object('advisor', NEW.advisor, 'allocations', NEW.allocations),
    NEW.updated_by, NEW.updated_by_email, NEW.updated_at,
    current_setting('agm.override_reason'), CASE WHEN TG_OP = 'INSERT' THEN import_source END);
  RETURN NEW;
END $$;

CREATE FUNCTION agm_accounting.reject_override_history_mutation()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN RAISE EXCEPTION 'Override history is append-only'; END $$;

CREATE TRIGGER prepare_override_change BEFORE INSERT OR UPDATE OR DELETE
ON public.management_commission_overrides FOR EACH ROW EXECUTE FUNCTION agm_accounting.prepare_override_change();
CREATE TRIGGER record_override_change AFTER INSERT OR UPDATE
ON public.management_commission_overrides FOR EACH ROW EXECUTE FUNCTION agm_accounting.record_override_change();
CREATE TRIGGER protect_override_history BEFORE UPDATE OR DELETE OR TRUNCATE
ON public.management_commission_override_history FOR EACH STATEMENT EXECUTE FUNCTION agm_accounting.reject_override_history_mutation();
CREATE TRIGGER protect_override_truncate BEFORE TRUNCATE
ON public.management_commission_overrides FOR EACH STATEMENT EXECUTE FUNCTION agm_accounting.reject_override_history_mutation();
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA agm_accounting FROM PUBLIC, anon, authenticated, service_role;
