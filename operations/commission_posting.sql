-- Additive management posting ledger. Sealed imported history is never modified.
CREATE TABLE public.commission_posting_batches (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  month_start date NOT NULL CHECK (extract(day FROM month_start)=1),
  revision integer NOT NULL CHECK (revision > 0),
  previous_id uuid REFERENCES public.commission_posting_batches(id),
  request_id uuid NOT NULL UNIQUE,
  review_hash text NOT NULL CHECK (review_hash ~ '^[0-9a-f]{64}$'),
  action text NOT NULL CHECK (action IN ('post','correct','reverse')),
  reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 1000),
  actor_id uuid NOT NULL REFERENCES public."user"(id),
  actor_email text NOT NULL,
  posted_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  snapshot jsonb NOT NULL CHECK (jsonb_typeof(snapshot)='object'),
  lines jsonb NOT NULL CHECK (jsonb_typeof(lines)='array' AND jsonb_array_length(lines) BETWEEN 1 AND 100000),
  UNIQUE (month_start, revision),
  CHECK ((revision=1 AND previous_id IS NULL AND action='post') OR
         (revision>1 AND previous_id IS NOT NULL AND action IN ('correct','reverse')))
);
ALTER TABLE public.commission_posting_batches ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.commission_posting_batches FROM PUBLIC, anon, authenticated, service_role;

CREATE FUNCTION agm_accounting.validate_posting_rows(items jsonb) RETURNS void
LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog AS $$
BEGIN
  IF jsonb_typeof(items) IS DISTINCT FROM 'array' OR jsonb_array_length(items)>100000 THEN
    RAISE EXCEPTION 'Invalid posting allocation array';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(items) r WHERE
      jsonb_typeof(r) IS DISTINCT FROM 'object' OR
      NOT (r ?& ARRAY['account','advisor','recipient','currency','classification','amount','percentage','override_version']) OR
      (r->>'account') !~ '^[A-Z][A-Z0-9]{1,31}$' OR
      length(btrim(r->>'advisor'))=0 OR length(btrim(r->>'recipient'))=0 OR
      (r->>'currency') !~ '^[A-Z]{3}$' OR
      r->>'classification' NOT IN ('Own','Referred','House') OR
      (r->>'amount')::numeric NOT BETWEEN -1e15 AND 1e15 OR
      (r->>'percentage')::numeric NOT BETWEEN 0 AND 100 OR (r->>'override_version')::integer<1 OR
      r->>'account' IS NULL OR r->>'advisor' IS NULL OR r->>'recipient' IS NULL OR
      r->>'currency' IS NULL OR r->>'classification' IS NULL OR r->>'amount' IS NULL OR
      r->>'percentage' IS NULL OR r->>'override_version' IS NULL) THEN
    RAISE EXCEPTION 'Invalid posting allocation values';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(items) r
    GROUP BY r->>'account',r->>'advisor',r->>'recipient',r->>'currency',r->>'classification' HAVING count(*)>1) THEN
    RAISE EXCEPTION 'Duplicate posting allocation identity';
  END IF;
END $$;

CREATE FUNCTION agm_accounting.protect_commission_posting() RETURNS trigger
LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog AS $$
DECLARE previous public.commission_posting_batches; actor public."user";
BEGIN
  IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'Posted commissions are immutable; append a correction or reversal'; END IF;
  PERFORM pg_advisory_xact_lock(hashtextextended('management_posting:'||NEW.month_start::text,0));
  SELECT * INTO STRICT actor FROM public."user"
    WHERE id=nullif(current_setting('agm.commission_actor_id',true),'')::uuid;
  IF lower(btrim(actor.email)) <> 'cr@agmtechnology.com' OR
     NOT coalesce('all'=ANY(string_to_array(actor.scopes,' ')),false) THEN
    RAISE EXCEPTION 'Only Cris may post management commissions';
  END IF;
  NEW.actor_id:=actor.id; NEW.actor_email:=actor.email; NEW.posted_at:=statement_timestamp();
  IF NEW.month_start >= date_trunc('month',timezone('America/Costa_Rica',statement_timestamp()))::date THEN
    RAISE EXCEPTION 'Only completed months may be posted';
  END IF;
  SELECT * INTO previous FROM public.commission_posting_batches
    WHERE month_start=NEW.month_start ORDER BY revision DESC LIMIT 1;
  IF NEW.previous_id IS DISTINCT FROM previous.id OR NEW.revision<>coalesce(previous.revision,0)+1 THEN
    RAISE EXCEPTION 'Posting revision changed; reload the month';
  END IF;
  IF previous.id IS NULL AND NEW.month_start <= (
    SELECT max(close_date) FROM public.commission_history_rows r
    JOIN public.commission_history_imports i ON i.id=r.import_id WHERE i.commission_type='management') THEN
    RAISE EXCEPTION 'Month overlaps the sealed historical baseline';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM public.commission_history_imports WHERE commission_type='management' AND state='verified') THEN
    RAISE EXCEPTION 'Historical management baseline is unavailable';
  END IF;
  IF NEW.snapshot->>'month' IS DISTINCT FROM to_char(NEW.month_start,'YYYY-MM') THEN
    RAISE EXCEPTION 'Snapshot month mismatch';
  END IF;
  PERFORM agm_accounting.validate_posting_rows(NEW.lines);
  PERFORM agm_accounting.validate_posting_rows(NEW.snapshot->'rows');
  IF NEW.action='reverse' THEN
    IF previous.id IS NULL OR jsonb_array_length(NEW.snapshot->'rows')<>0 THEN
      RAISE EXCEPTION 'Reversal requires an existing month and an empty target';
    END IF;
  ELSE
    IF NEW.snapshot->>'status' IS DISTINCT FROM 'monthly_preview' OR
       NEW.snapshot->>'invalid_fee_rows' IS DISTINCT FROM '0' OR
       jsonb_array_length(NEW.snapshot->'issues') IS DISTINCT FROM 0 OR
       jsonb_array_length(NEW.snapshot->'warnings') IS DISTINCT FROM 0 OR
       jsonb_array_length(NEW.snapshot->'rows')=0 OR
       NEW.snapshot#>>'{source,kind}' IS DISTINCT FROM 'archive' OR
       NEW.snapshot#>>'{source,sha256}' IS NULL OR NEW.snapshot#>>'{source,extract_end}' IS NULL OR
       NEW.snapshot#>>'{source,sha256}' !~ '^[0-9a-f]{64}$' OR
       (NEW.snapshot#>>'{source,extract_end}')::date < (NEW.month_start+interval '1 month - 1 day')::date THEN
      RAISE EXCEPTION 'Incomplete or invalid monthly snapshot';
    END IF;
  END IF;
  -- Independently verify that the entire immutable batch is precisely the
  -- difference between reviewed target allocations and the prior snapshot.
  IF EXISTS (
    WITH changes AS (
      SELECT r->>'account' a,r->>'advisor' d,r->>'recipient' b,r->>'currency' c,r->>'classification' k,(r->>'amount')::numeric v
        FROM jsonb_array_elements(NEW.snapshot->'rows') r
      UNION ALL
      SELECT r->>'account',r->>'advisor',r->>'recipient',r->>'currency',r->>'classification',-(r->>'amount')::numeric
        FROM jsonb_array_elements(coalesce(previous.snapshot->'rows','[]'::jsonb)) r
    ), expected AS (SELECT a,d,b,c,k,sum(v) v FROM changes GROUP BY a,d,b,c,k), actual AS (
      SELECT r->>'account' a,r->>'advisor' d,r->>'recipient' b,r->>'currency' c,r->>'classification' k,(r->>'amount')::numeric v
        FROM jsonb_array_elements(NEW.lines) r)
    SELECT 1 FROM expected e FULL JOIN actual a USING(a,d,b,c,k)
      WHERE coalesce(e.v,0)<>coalesce(a.v,0)
  ) THEN RAISE EXCEPTION 'Posting lines do not reconcile to target snapshot'; END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER protect_commission_posting_insert BEFORE INSERT OR UPDATE OR DELETE
  ON public.commission_posting_batches FOR EACH ROW EXECUTE FUNCTION agm_accounting.protect_commission_posting();
CREATE TRIGGER protect_commission_posting_truncate BEFORE TRUNCATE
  ON public.commission_posting_batches FOR EACH STATEMENT EXECUTE FUNCTION agm_accounting.protect_commission_posting();
REVOKE ALL ON FUNCTION agm_accounting.validate_posting_rows(jsonb) FROM PUBLIC, anon, authenticated, service_role;
REVOKE ALL ON FUNCTION agm_accounting.protect_commission_posting() FROM PUBLIC, anon, authenticated, service_role;
COMMENT ON TABLE public.commission_posting_batches IS 'Immutable management monthly snapshots and exact allocation deltas. Initial month unique; corrections/reversals append revisions. No payment or external invoice issuance.';
