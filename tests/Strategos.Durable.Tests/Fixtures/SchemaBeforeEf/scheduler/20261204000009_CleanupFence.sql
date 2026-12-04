ALTER TABLE strategos_schedule.portable_handover ADD COLUMN cleanup_fenced boolean NOT NULL DEFAULT false;

INSERT INTO strategos_schedule.migration(version) VALUES (9);
