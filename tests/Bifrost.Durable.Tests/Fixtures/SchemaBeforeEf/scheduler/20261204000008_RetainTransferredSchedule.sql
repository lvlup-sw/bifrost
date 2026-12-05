CREATE FUNCTION strategos_schedule.retain_transferred_schedule() RETURNS trigger
LANGUAGE plpgsql AS $body$
BEGIN
    RAISE EXCEPTION 'The transferred schedule is read-only' USING ERRCODE = '23514';
END;
$body$;

INSERT INTO strategos_schedule.migration(version) VALUES (8);
