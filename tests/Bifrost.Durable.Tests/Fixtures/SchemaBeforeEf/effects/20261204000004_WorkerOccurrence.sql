CREATE INDEX worker_effect_occurrence ON bifrost_effects.review_case
    (tenant, occurrence_id, item_key)
    WHERE kind IN (1, 2);

INSERT INTO bifrost_effects.migration(version) VALUES (4);
