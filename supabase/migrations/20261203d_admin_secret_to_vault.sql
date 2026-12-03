-- Security step 2: admin secret moves to Supabase Vault.
--
-- The x-admin-secret value was typed into 6 functions (and 12 migrations /
-- 3 scripts) in a PUBLIC repo. It has been rotated; the new value lives only
-- in Vault (name 'admin_secret'), the edge-function env, scripts/pipeline/.env
-- and the GitHub Actions secret. Functions read it via public._admin_secret(),
-- which is not executable by anon/authenticated.
--
-- Vault row is created OUT OF BAND (never committed):
--   select vault.create_secret('<value>', 'admin_secret', 'x-admin-secret for edge fns');
-- Rotate later with vault.update_secret(id, '<new>') + `supabase secrets set ADMIN_SECRET=`.

BEGIN;

CREATE OR REPLACE FUNCTION public._admin_secret()
RETURNS text
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ''
AS $$
  SELECT decrypted_secret FROM vault.decrypted_secrets WHERE name = 'admin_secret' LIMIT 1;
$$;
REVOKE EXECUTE ON FUNCTION public._admin_secret() FROM PUBLIC, anon, authenticated;

-- ── _orch_dispatch(text) (1 literal(s) replaced) ──
CREATE OR REPLACE FUNCTION public._orch_dispatch(p_job_name text)
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
AS $function$
DECLARE
  v_job        public.orch_jobs;
  v_url        TEXT;
  v_request_id BIGINT := NULL;
BEGIN
  SELECT * INTO v_job FROM public.orch_jobs WHERE job_name = p_job_name;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'orch_jobs has no row for %', p_job_name;
  END IF;

  IF v_job.worker_kind = 'edge_function' THEN
    v_url := format(
      'https://ehlzbwtrsxaaukurekau.supabase.co/functions/v1/%s',
      v_job.worker_target
    );
    SELECT net.http_post(
      url := v_url,
      headers := jsonb_build_object(
        'Content-Type',    'application/json',
        'Authorization',   'Bearer sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
        'apikey',          'sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
        'x-admin-secret',  public._admin_secret()
      ),
      body := v_job.worker_payload,
      timeout_milliseconds := 600000
    ) INTO v_request_id;
  ELSIF v_job.worker_kind = 'sql_function' THEN
    -- 20260608d: capture wrapper's bigint return (was: discarded).
    -- HTTP-firing wrappers return the pg_net request_id so the
    -- reconciler can join to net._http_response. Pure-SQL wrappers
    -- return NULL.
    EXECUTE 'SELECT ' || v_job.worker_target || '($1)'
      INTO v_request_id
      USING v_job.worker_payload;
  ELSIF v_job.worker_kind = 'noop' THEN
    NULL;
  END IF;

  RETURN v_request_id;
END;
$function$;

-- ── _fire_weekly_tide_refresh() (1 literal(s) replaced) ──
CREATE OR REPLACE FUNCTION public._fire_weekly_tide_refresh()
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
 SET search_path TO 'public'
AS $function$
DECLARE
  request_id bigint;
BEGIN
  SELECT net.http_post(
    url     := 'https://ehlzbwtrsxaaukurekau.supabase.co/functions/v1/refresh-tide-stations',
    headers := jsonb_build_object(
      'Content-Type',   'application/json',
      'Authorization',  'Bearer sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
      'apikey',         'sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
      'x-admin-secret', public._admin_secret()
    ),
    body    := '{"force_full": true, "limit": 500}'::jsonb,
    timeout_milliseconds := 300000   -- 5 min cap (was 30 min for the legacy path)
  ) INTO request_id;
  RETURN request_id;
END;
$function$;

-- ── _fire_daily_dog_park_refresh() (1 literal(s) replaced) ──
CREATE OR REPLACE FUNCTION public._fire_daily_dog_park_refresh()
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
AS $function$ declare request_id bigint; begin select net.http_post(url := 'https://ehlzbwtrsxaaukurekau.supabase.co/functions/v1/daily-dog-park-refresh', headers := jsonb_build_object('Content-Type', 'application/json', 'Authorization', 'Bearer sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk', 'apikey', 'sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk', 'x-admin-secret', public._admin_secret()), body := '{"skip_recent_hours": 22, "limit": 40}'::jsonb, timeout_milliseconds := 600000) into request_id; return request_id; end $function$;

-- ── _orch_w_noaa_station_health_audit(jsonb) (1 literal(s) replaced) ──
CREATE OR REPLACE FUNCTION public._orch_w_noaa_station_health_audit(p jsonb)
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
AS $function$
DECLARE
  request_id bigint;
BEGIN
  SELECT net.http_post(
    url := 'https://ehlzbwtrsxaaukurekau.supabase.co/functions/v1/audit-noaa-stations',
    headers := jsonb_build_object(
      'Content-Type',   'application/json',
      'Authorization',  'Bearer sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
      'apikey',         'sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
      'x-admin-secret', public._admin_secret()
    ),
    body := '{}'::jsonb,
    timeout_milliseconds := 150000
  ) INTO request_id;
  RETURN request_id;
END;
$function$;

-- ── _fire_daily_beach_refresh() (1 literal(s) replaced) ──
CREATE OR REPLACE FUNCTION public._fire_daily_beach_refresh()
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
AS $function$ declare request_id bigint; begin select net.http_post(url := 'https://ehlzbwtrsxaaukurekau.supabase.co/functions/v1/daily-beach-refresh', headers := jsonb_build_object('Content-Type', 'application/json', 'Authorization', 'Bearer sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk', 'apikey', 'sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk', 'x-admin-secret', public._admin_secret()), body := '{"skip_recent_hours": 22, "limit": 40}'::jsonb, timeout_milliseconds := 600000) into request_id; return request_id; end $function$;

-- ── _fire_daily_beach_refresh_for_fid(bigint) (1 literal(s) replaced) ──
CREATE OR REPLACE FUNCTION public._fire_daily_beach_refresh_for_fid(p_fid bigint)
 RETURNS bigint
 LANGUAGE plpgsql
 SECURITY DEFINER
 SET search_path TO 'public', 'pg_catalog'
AS $function$
declare
  request_id bigint;
  v_location_id text;
begin
  -- Look up the location_id for this fid. If the row doesn't have a
  -- location_id (rare, e.g., partially-seeded), skip silently.
  select location_id into v_location_id
    from public.beaches_gold where fid = p_fid;
  if v_location_id is null then return null; end if;

  select net.http_post(
    url     := 'https://ehlzbwtrsxaaukurekau.supabase.co/functions/v1/daily-beach-refresh',
    headers := jsonb_build_object(
      'Content-Type',   'application/json',
      'Authorization',  'Bearer sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
      'apikey',         'sb_publishable_lAg7YdZ3w7S5fN8jgiExKQ_3-KtW3xk',
      'x-admin-secret', public._admin_secret()
    ),
    body    := jsonb_build_object('location_ids', jsonb_build_array(v_location_id)),
    timeout_milliseconds := 600000
  ) into request_id;
  return request_id;
end $function$;

COMMIT;
