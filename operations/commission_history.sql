-- Additive historical copy only. Existing reporting routes continue reading Drive.
-- Canonical operational SQL; apply through the connected Supabase migration tool.
CREATE TABLE public.commission_history_imports (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  commission_type text NOT NULL UNIQUE CHECK (commission_type IN ('brokerage', 'management')),
  source_file_id text NOT NULL,
  source_file_name text NOT NULL,
  source_sheet text NOT NULL,
  source_file_sha256 text NOT NULL CHECK (source_file_sha256 ~ '^[0-9a-f]{64}$'),
  source_version text NOT NULL,
  source_modified_at timestamptz NOT NULL,
  source_size bigint NOT NULL CHECK (source_size > 0),
  source_columns jsonb NOT NULL CHECK (jsonb_typeof(source_columns) = 'array'),
  expected_rows integer NOT NULL CHECK (expected_rows > 0),
  expected_rows_sha256 text NOT NULL CHECK (expected_rows_sha256 ~ '^[0-9a-f]{64}$'),
  expected_amount numeric NOT NULL,
  state text NOT NULL DEFAULT 'loading' CHECK (state IN ('loading', 'verified')),
  imported_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  imported_by text NOT NULL DEFAULT session_user,
  authorization_note text NOT NULL CHECK (length(btrim(authorization_note)) > 0),
  verified_at timestamptz,
  verification jsonb,
  UNIQUE (source_file_id, source_sheet, source_file_sha256),
  CHECK ((state = 'loading' AND verified_at IS NULL AND verification IS NULL)
      OR (state = 'verified' AND verified_at IS NOT NULL AND verification IS NOT NULL))
);

CREATE TABLE public.commission_history_rows (
  import_id uuid NOT NULL REFERENCES public.commission_history_imports(id),
  source_row_number integer NOT NULL CHECK (source_row_number >= 2),
  source_payload_text text NOT NULL,
  source_payload jsonb NOT NULL CHECK (jsonb_typeof(source_payload) = 'object'),
  row_sha256 text GENERATED ALWAYS AS
    (encode(extensions.digest(source_payload_text, 'sha256'), 'hex')) STORED,
  close_date date NOT NULL,
  account text NOT NULL,
  advisor text NOT NULL,
  beneficiary text NOT NULL,
  amount numeric NOT NULL,
  -- The historical sources have no currency column. Do not invent USD or FX.
  currency text CHECK (currency IS NULL),
  PRIMARY KEY (import_id, source_row_number),
  CHECK (source_payload = source_payload_text::jsonb),
  CHECK (jsonb_typeof(source_payload->'Amount') = 'number'),
  CHECK (close_date = left(source_payload->>'Close Date', 10)::date),
  CHECK (account = source_payload->>'Account'),
  CHECK (advisor = source_payload->>'Advisor Name'),
  CHECK (beneficiary = source_payload->>'Beneficiary'),
  CHECK (amount = (source_payload->>'Amount')::numeric)
);
CREATE INDEX commission_history_rows_date ON public.commission_history_rows (close_date);
CREATE INDEX commission_history_rows_account ON public.commission_history_rows (account, close_date);
CREATE INDEX commission_history_rows_beneficiary ON public.commission_history_rows (beneficiary, close_date);

ALTER TABLE public.commission_history_imports ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.commission_history_rows ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.commission_history_imports FROM PUBLIC, anon, authenticated, service_role;
REVOKE ALL ON public.commission_history_rows FROM PUBLIC, anon, authenticated, service_role;

CREATE FUNCTION agm_accounting.protect_commission_history()
RETURNS trigger LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
DECLARE parent public.commission_history_imports;
BEGIN
  IF TG_OP IN ('DELETE', 'TRUNCATE') OR (TG_TABLE_NAME = 'commission_history_rows' AND TG_OP = 'UPDATE') THEN
    RAISE EXCEPTION 'Historical commissions are append-only';
  END IF;
  IF TG_TABLE_NAME = 'commission_history_imports' THEN
    IF OLD.state = 'verified'
       OR (to_jsonb(NEW) - ARRAY['state','verified_at','verification'])
          IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['state','verified_at','verification'])
       OR NEW.state <> 'verified' THEN
      RAISE EXCEPTION 'Import provenance is immutable';
    END IF;
    RETURN NEW;
  END IF;
  SELECT * INTO STRICT parent FROM public.commission_history_imports WHERE id = NEW.import_id FOR UPDATE;
  IF parent.state <> 'loading' OR NEW.source_row_number > parent.expected_rows + 1 THEN
    RAISE EXCEPTION 'Import is sealed or row is outside the source range';
  END IF;
  IF (SELECT jsonb_agg(key ORDER BY key COLLATE "C") FROM jsonb_object_keys(NEW.source_payload) AS key)
      IS DISTINCT FROM parent.source_columns THEN
    RAISE EXCEPTION 'Source columns differ from import provenance';
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER protect_commission_history_import
BEFORE UPDATE OR DELETE ON public.commission_history_imports
FOR EACH ROW EXECUTE FUNCTION agm_accounting.protect_commission_history();
CREATE TRIGGER protect_commission_history_import_truncate
BEFORE TRUNCATE ON public.commission_history_imports
FOR EACH STATEMENT EXECUTE FUNCTION agm_accounting.protect_commission_history();
CREATE TRIGGER protect_commission_history_row
BEFORE INSERT OR UPDATE OR DELETE ON public.commission_history_rows
FOR EACH ROW EXECUTE FUNCTION agm_accounting.protect_commission_history();
CREATE TRIGGER protect_commission_history_row_truncate
BEFORE TRUNCATE ON public.commission_history_rows
FOR EACH STATEMENT EXECUTE FUNCTION agm_accounting.protect_commission_history();

-- Exact existing rows are a no-op, including after sealing. Changed retries fail.
CREATE FUNCTION agm_accounting.append_commission_history_rows(target uuid, batch jsonb)
RETURNS integer LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
DECLARE parent public.commission_history_imports; inserted integer;
BEGIN
  SELECT * INTO STRICT parent FROM public.commission_history_imports WHERE id = target FOR UPDATE;
  IF jsonb_typeof(batch) <> 'array' OR jsonb_array_length(batch) NOT BETWEEN 1 AND 2000 THEN
    RAISE EXCEPTION 'Expected a bounded nonempty row batch';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(batch) r WHERE jsonb_typeof(r) <> 'array' OR jsonb_array_length(r) <> 2)
     OR (SELECT count(*) <> count(DISTINCT (r->>0)::integer) FROM jsonb_array_elements(batch) r) THEN
    RAISE EXCEPTION 'Invalid or repeated source row identity';
  END IF;
  IF EXISTS (
    SELECT 1 FROM jsonb_array_elements(batch) r
    JOIN public.commission_history_rows h ON h.import_id = target AND h.source_row_number = (r->>0)::integer
    WHERE h.source_payload_text IS DISTINCT FROM r->>1
  ) THEN RAISE EXCEPTION 'Conflicting historical row; existing data was not changed'; END IF;
  IF parent.state = 'verified' AND EXISTS (
    SELECT 1 FROM jsonb_array_elements(batch) r WHERE NOT EXISTS (
      SELECT 1 FROM public.commission_history_rows h WHERE h.import_id = target AND h.source_row_number = (r->>0)::integer
    )
  ) THEN RAISE EXCEPTION 'Verified import is sealed'; END IF;
  INSERT INTO public.commission_history_rows
    (import_id, source_row_number, source_payload_text, source_payload, close_date, account, advisor, beneficiary, amount)
  SELECT target, (r->>0)::integer, r->>1, (r->>1)::jsonb,
    left((r->>1)::jsonb->>'Close Date',10)::date,
    (r->>1)::jsonb->>'Account', (r->>1)::jsonb->>'Advisor Name',
    (r->>1)::jsonb->>'Beneficiary', ((r->>1)::jsonb->>'Amount')::numeric
  FROM jsonb_array_elements(batch) r
  WHERE NOT EXISTS (SELECT 1 FROM public.commission_history_rows h
    WHERE h.import_id = target AND h.source_row_number = (r->>0)::integer);
  GET DIAGNOSTICS inserted = ROW_COUNT;
  RETURN inserted;
END $$;

CREATE FUNCTION agm_accounting.verify_commission_history_import(target uuid)
RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
DECLARE parent public.commission_history_imports; receipt jsonb; actual_rows integer; actual_sha text; actual_amount numeric;
BEGIN
  SELECT * INTO STRICT parent FROM public.commission_history_imports WHERE id = target FOR UPDATE;
  SELECT count(*), encode(extensions.digest(string_agg(source_row_number::text || E'\t' || source_payload_text, E'\n' ORDER BY source_row_number), 'sha256'),'hex'), sum(amount)
    INTO actual_rows, actual_sha, actual_amount FROM public.commission_history_rows WHERE import_id = target;
  IF actual_rows <> parent.expected_rows OR actual_sha IS DISTINCT FROM parent.expected_rows_sha256
     OR actual_amount IS DISTINCT FROM parent.expected_amount THEN
    RAISE EXCEPTION 'Historical import failed exact row/count/amount verification';
  END IF;
  SELECT jsonb_build_object('rows',actual_rows,'rows_sha256',actual_sha,'amount',actual_amount,
      'first_close_date',min(close_date),'last_close_date',max(close_date),
      'negative_rows',count(*) FILTER (WHERE amount < 0),'zero_rows',count(*) FILTER (WHERE amount = 0),
      'unknown_currency_rows',count(*) FILTER (WHERE currency IS NULL))
    INTO receipt FROM public.commission_history_rows WHERE import_id = target;
  IF parent.state = 'loading' THEN
    UPDATE public.commission_history_imports SET state = 'verified', verified_at = statement_timestamp(), verification = receipt WHERE id = target;
  ELSIF parent.verification IS DISTINCT FROM receipt THEN RAISE EXCEPTION 'Stored verification differs';
  END IF;
  RETURN receipt;
END $$;
REVOKE ALL ON FUNCTION agm_accounting.protect_commission_history() FROM PUBLIC, anon, authenticated, service_role;
REVOKE ALL ON FUNCTION agm_accounting.append_commission_history_rows(uuid,jsonb) FROM PUBLIC, anon, authenticated, service_role;
REVOKE ALL ON FUNCTION agm_accounting.verify_commission_history_import(uuid) FROM PUBLIC, anon, authenticated, service_role;
COMMENT ON TABLE public.commission_history_imports IS 'Owner-authorized historical source snapshots. Stage 1 only; reporting remains on Drive. One reviewed baseline per commission type.';
COMMENT ON TABLE public.commission_history_rows IS 'Original materialized worksheet/report rows with source row identity, exact JSON payload and unrestricted numeric precision. Unknown currency is NULL; no recalculation or deduplication.';
