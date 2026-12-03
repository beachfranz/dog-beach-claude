-- Little Corona Del Mar Beach (fids 6098, 8339) is NOT off-leash.
-- fid 8339 was entity-promoted with has_off_leash/off_leash_flag = true even
-- though its own zone_rules carry no off-leash section (Newport Beach: leashed,
-- 10am–4:30pm prohibited). Pin both rows as manual_curator so
-- promote_entity_dogs_to_beach_dog_policy / promote_canonical_* skip them.

UPDATE public.beach_dog_policy
   SET has_off_leash  = false,
       off_leash_flag = false,
       has_on_leash   = true,
       leash_policy   = 'on_leash',
       source         = 'manual_curator',
       curated_at     = now(),
       notes          = 'Manual 2026-12-03: Little Corona is on-leash only, not off-leash (Franz). Prior: ' || coalesce(notes, '')
 WHERE arena_group_id IN (6098, 8339);
