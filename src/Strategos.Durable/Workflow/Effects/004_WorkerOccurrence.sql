CREATE INDEX worker_effect_occurrence ON strategos_effects.review_case
    (tenant, occurrence_id, item_key)
    WHERE kind IN (1, 2);
