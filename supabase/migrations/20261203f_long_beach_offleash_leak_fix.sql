-- Long Beach off-leash leak: LBMC §6.16.310 (the off-leash dog exercise area
-- between Granada Ave and Roycroft Ave = Rosie's Dog Beach, fid 6411) was
-- attached to every Long Beach beach. §6.16.090 prohibits dogs on the other
-- city beaches. Pin these five as no-dogs, manual_curator so the entity /
-- canonical / zone_rules promoters skip them.
--
--   9625 Mother's Beach, 9626 Peninsula Beach, 6265 Bayshore Beach,
--   8269 Alamitos Bay Beach, 8726 Long Beach City Beach
--
-- zone_rules: drop the leaked 06:00–22:00 off_leash window from the global
-- section, and replace any off-leash sand section with not_allowed.
-- Belmont Shore Beach (8727) adjoins Rosie's and is left alone.

UPDATE public.beach_dog_policy
   SET zone_rules = jsonb_set(
         zone_rules,
         '{regions,0,sections}',
         (zone_rules #> '{regions,0,sections}')
           || CASE WHEN zone_rules #> '{regions,0,sections,global}' IS NOT NULL
                   THEN jsonb_build_object('global', (zone_rules #> '{regions,0,sections,global}') - 'time_windows')
                   ELSE '{}'::jsonb END
           || CASE WHEN coalesce(zone_rules #>> '{regions,0,sections,sand,rule}', '') LIKE 'off_leash%'
                   THEN jsonb_build_object('sand', jsonb_build_object(
                          'rule', 'not_allowed',
                          'evidence', jsonb_build_object(
                            'source', 'municipal_code',
                            'authority_tier', 31,
                            'citation', 'Long Beach Municipal Code §6.16.090 (Dogs prohibited on beaches or schoolgrounds)',
                            'source_url', 'https://library.municode.com/ca/long_beach/codes/municipal_code?nodeId=TIT6AN_CH6.16ANRE_6.16.090DOPRBESC',
                            'curator_note', 'Manual 2026-12-03: §6.16.310 off-leash area covers only Rosie''s Dog Beach (Granada–Roycroft); not this beach.')))
                   ELSE '{}'::jsonb END)
 WHERE arena_group_id IN (9625, 9626, 6265, 8269, 8726)
   AND zone_rules #> '{regions,0,sections}' IS NOT NULL;

UPDATE public.beach_dog_policy
   SET dogs_allowed   = 'no',
       leash_policy   = 'no_access',
       has_on_leash   = false,
       has_off_leash  = false,
       off_leash_flag = false,
       source         = 'manual_curator',
       curated_at     = now(),
       notes          = 'Manual 2026-12-03: no dogs (LBMC §6.16.090); Rosie''s §6.16.310 off-leash area had leaked here. Prior: ' || coalesce(notes, '')
 WHERE arena_group_id IN (9625, 9626, 6265, 8269, 8726);
