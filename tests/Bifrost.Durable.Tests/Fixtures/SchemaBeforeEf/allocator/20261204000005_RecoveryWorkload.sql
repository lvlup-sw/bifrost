CREATE TABLE strategos_allocation.workload_receipt (
    permit_id uuid PRIMARY KEY,
    installation text COLLATE "C" NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    tenant text COLLATE "C",
    scope text COLLATE "C",
    operation_id uuid NOT NULL,
    mutation smallint NOT NULL CHECK (mutation IN (1,2)),
    CHECK ((tenant IS NULL) = (scope IS NULL))
);

INSERT INTO strategos_allocation.migration(version) VALUES (5);
