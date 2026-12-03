-- Security lockdown, step 1: the public anon key can no longer write.
--
-- Audit 2026-12-03: 108/165 public tables had RLS off with full anon
-- INSERT/UPDATE/DELETE grants (confirmed by a rolled-back UPDATE as anon on
-- arena + beach_advisory), and 191 SECURITY DEFINER functions were
-- EXECUTE-able by anon. The anon key ships in every HTML page, so anyone
-- could vandalize the catalog.
--
-- This migration:
--   1. Guarantees service_role keeps full access (edge functions use it).
--   2. Revokes every write privilege on public tables/sequences from anon +
--      authenticated. Reads are unchanged (catalog data is public by design;
--      PII tables already have RLS with no anon policy).
--   3. Revokes EXECUTE from PUBLIC/anon/authenticated on every SECURITY
--      DEFINER function except the dependency closure of the RPCs the public
--      pages call (find/demo/beach/mobile-beach/detail/dog-park + curate*
--      read RPCs). Invoker functions stay callable: they run with anon's
--      privileges, which no longer include writes.
--   4. Default privileges: future tables created by postgres don't grant
--      writes to anon/authenticated.
--
-- NOT covered (follow-ups): new SECURITY DEFINER functions still default to
-- PUBLIC EXECUTE — grant/revoke explicitly. Admin tools that wrote via anon
-- (beach-operator-editor, beaches-all-map, curate.html approve) now fail and
-- need an admin edge-function path.

BEGIN;

-- 1. service_role keeps everything
GRANT ALL     ON ALL TABLES    IN SCHEMA public TO service_role;
GRANT ALL     ON ALL SEQUENCES IN SCHEMA public TO service_role;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO service_role;

-- 2. no writes from the public key
REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
  ON ALL TABLES IN SCHEMA public FROM anon, authenticated;
REVOKE USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA public FROM anon, authenticated;

-- 3. SECURITY DEFINER functions: allowlist only
DO $$
DECLARE
  r record;
  v_allow text[] := ARRAY[
    '_advisory_base_for_severity',
    '_advisory_severity_rank',
    '_beach_closures_from_policy',
    '_dog_access_score_v3',
    '_find_best_window_v2',
    '_format_hour_range',
    '_score_v2_compose',
    '_v2_first_closure_section',
    '_v2_is_hour_closed',
    '_v2_lookup_band',
    '_v2_status_from_score',
    '_water_access_base_v3',
    '_water_access_class_v3',
    '_zone_leash_class',
    'compute_beach_hourly_v2',
    'compute_dog_park_hourly_v2',
    'compute_dog_park_score_v2',
    'find_alternatives_for_detail',
    'get_auto_curated_beach_fids',
    'get_beach_advisories',
    'get_beach_info',
    'get_curation_progress',
    'get_curation_states',
    'get_dog_photo_fids',
    'get_location_curation_progress',
    'get_nearest_dog_park_for_beach',
    'get_no_photo_fids',
    'get_uncurated_dog_batch',
    'get_uncurated_dog_count',
    'nearest_dog_parks',
    'st_asgeojson',
    'st_distance',
    'st_dwithin',
    'st_makepoint',
    'st_setsrid',
    'st_x',
    'st_y',
    'weather_for_point',
    'weather_grid_bin_lat',
    'weather_grid_bin_lon'
  ];
  n int := 0;
BEGIN
  FOR r IN
    SELECT p.oid::regprocedure AS sig
      FROM pg_proc p
     WHERE p.pronamespace = 'public'::regnamespace
       AND p.prosecdef
       AND p.proname <> ALL (v_allow)
       AND NOT EXISTS (SELECT 1 FROM pg_depend d
                        WHERE d.objid = p.oid AND d.deptype = 'e')   -- skip extension-owned
  LOOP
    EXECUTE format('REVOKE EXECUTE ON ROUTINE %s FROM PUBLIC, anon, authenticated', r.sig);
    n := n + 1;
  END LOOP;
  RAISE NOTICE 'revoked EXECUTE on % SECURITY DEFINER functions', n;
END $$;

-- 4. future tables: no anon writes by default
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
  REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON TABLES FROM anon, authenticated;

COMMIT;
