ALTER TABLE strategos_allocation.intent
    ALTER COLUMN payload DROP NOT NULL,
    ADD COLUMN receipt_replay_until timestamptz,
    ADD COLUMN pruned_at timestamptz,
    DROP CONSTRAINT intent_check4,
    ADD CONSTRAINT intent_outcome_kind CHECK (outcome_kind IS NULL OR (work_id IS NOT NULL AND outcome_kind BETWEEN 1 AND 5)),
    ADD CONSTRAINT intent_pruned_payload CHECK ((payload IS NULL) = (pruned_at IS NOT NULL)),
    ADD CONSTRAINT intent_pruned_receipt CHECK (
        pruned_at IS NULL OR (
            work_id IS NOT NULL AND outcome_kind IS NOT NULL AND outcome_kind IN (1, 2, 3, 5)
            AND receipt_replay_until IS NOT NULL AND pruned_at >= receipt_replay_until
        )
    );

ALTER TABLE strategos_allocation.outcome
    DROP CONSTRAINT outcome_outcome_kind_check,
    ADD CONSTRAINT outcome_kind_check CHECK (outcome_kind BETWEEN 1 AND 5);
