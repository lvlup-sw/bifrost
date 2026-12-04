ALTER TABLE strategos_schedule.occurrence ADD COLUMN archived boolean NOT NULL DEFAULT false;
ALTER TABLE strategos_schedule.occurrence ADD CONSTRAINT occurrence_archive_marker
    CHECK (NOT archived OR (disposition = 1 AND work_id IS NOT NULL AND body = '{}'::jsonb));
CREATE TABLE strategos_schedule.archived_occurrence (
    id text COLLATE "C" PRIMARY KEY REFERENCES strategos_schedule.occurrence (id),
    body jsonb NOT NULL
);

INSERT INTO strategos_schedule.migration(version) VALUES (5);
