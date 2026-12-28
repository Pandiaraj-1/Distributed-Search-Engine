-- Run with psql -X -1 -v ON_ERROR_STOP=1 while writers are stopped.
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '60s';
LOCK TABLE public.links IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT count(*) FROM pg_attribute a JOIN pg_collation c ON c.oid=a.attcollation
        WHERE a.attrelid='public.links'::regclass AND a.attname IN ('source_url','target_url')
        AND a.atttypid='text'::regtype AND c.collisdeterministic) <> 2
        OR EXISTS (SELECT FROM public.links WHERE source_url IS NULL OR target_url IS NULL)
    THEN RAISE EXCEPTION 'Unexpected links schema or incomplete edge'; END IF;
END $$;

CREATE TABLE IF NOT EXISTS public.searchx_edge_keys (
    source_url text NOT NULL, target_url text NOT NULL,
    PRIMARY KEY (source_url,target_url)
);
INSERT INTO public.searchx_edge_keys
SELECT DISTINCT source_url,target_url FROM public.links
ON CONFLICT (source_url,target_url) DO NOTHING;

CREATE OR REPLACE FUNCTION public.searchx_claim_edge() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.source_url,NEW.target_url) IS DISTINCT FROM (OLD.source_url,OLD.target_url)
        THEN RAISE EXCEPTION 'Directed edge identities are immutable'; END IF;
        RETURN NEW;
    END IF;
    INSERT INTO public.searchx_edge_keys VALUES (NEW.source_url,NEW.target_url)
        ON CONFLICT (source_url,target_url) DO NOTHING;
    IF NOT FOUND THEN RETURN NULL; END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE TRIGGER searchx_preserve_edges
BEFORE INSERT OR UPDATE ON public.links
FOR EACH ROW EXECUTE FUNCTION public.searchx_claim_edge();
