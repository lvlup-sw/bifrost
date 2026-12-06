CREATE TABLE bifrost_schedule.portable_handover (
    source_key text COLLATE "C" PRIMARY KEY, decision uuid UNIQUE NOT NULL,
    request_digest text COLLATE "C" NOT NULL, service text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL, schedule_key text COLLATE "C" NOT NULL,
    UNIQUE (service, tenant, schedule_key)
);
CREATE TABLE bifrost_schedule.portable_manual_receipt (
    service text COLLATE "C" NOT NULL, tenant text COLLATE "C" NOT NULL, schedule_key text COLLATE "C" NOT NULL,
    request_id text COLLATE "C" NOT NULL, original_id text COLLATE "C" NOT NULL,
    PRIMARY KEY (service, tenant, schedule_key, request_id),
    FOREIGN KEY (service, tenant, schedule_key) REFERENCES bifrost_schedule.portable_handover (service, tenant, schedule_key)
);

INSERT INTO bifrost_schedule.migration(version) VALUES (7);
