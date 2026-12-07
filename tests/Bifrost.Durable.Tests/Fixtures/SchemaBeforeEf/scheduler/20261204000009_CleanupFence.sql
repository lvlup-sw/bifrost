ALTER TABLE bifrost_schedule.portable_handover ADD COLUMN cleanup_fenced boolean NOT NULL DEFAULT false;

INSERT INTO bifrost_schedule.migration(version) VALUES (9);
