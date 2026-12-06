-- Existing rows may have been claimed before attempt history was installed.
ALTER TABLE bifrost_allocation.intent ADD COLUMN ever_leased boolean;
ALTER TABLE bifrost_allocation.intent ALTER COLUMN ever_leased SET DEFAULT false;

CREATE FUNCTION bifrost_allocation.remember_lease() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.lease_id IS NOT NULL THEN
        NEW.ever_leased := true;
    ELSIF TG_OP = 'UPDATE' THEN
        NEW.ever_leased := OLD.ever_leased;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER remember_lease BEFORE INSERT OR UPDATE OF lease_id, ever_leased ON bifrost_allocation.intent
    FOR EACH ROW EXECUTE FUNCTION bifrost_allocation.remember_lease();

INSERT INTO bifrost_allocation.migration(version) VALUES (14);
