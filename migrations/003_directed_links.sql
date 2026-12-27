-- PostgreSQL 14. Run using psql -X -1 -v ON_ERROR_STOP=1 after a verified
-- backup, with writers paused. LOCK fails outside an explicit transaction.
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '120s';
LOCK TABLE public.links IN ACCESS EXCLUSIVE MODE;

-- Fail closed on unexpected schemas before selecting physical survivors.
DO $$
BEGIN
    IF (SELECT count(*) FROM pg_attribute
        WHERE attrelid = 'public.links'::regclass AND attnum > 0 AND NOT attisdropped) <> 2
       OR (SELECT count(*) FROM pg_attribute a
           JOIN pg_collation c ON c.oid = a.attcollation
           WHERE a.attrelid = 'public.links'::regclass
             AND a.attname IN ('source_url', 'target_url')
             AND a.atttypid = 'text'::regtype AND c.collisdeterministic) <> 2 THEN
        RAISE EXCEPTION 'Unexpected links schema or non-deterministic collation';
    END IF;
END $$;

-- Exact stored text, directional. Only complete endpoints define an edge.
-- Retain removed historical edges and preserve one physical copy of each pair.
WITH numbered AS (
    SELECT ctid, source_url, target_url,
           row_number() OVER (PARTITION BY source_url, target_url ORDER BY ctid) AS n
    FROM public.links
)
DELETE FROM public.links AS l USING numbered AS d
WHERE l.ctid = d.ctid
  AND (d.source_url IS NULL OR d.target_url IS NULL OR d.n > 1);

ALTER TABLE public.links
    ALTER COLUMN source_url SET NOT NULL,
    ALTER COLUMN target_url SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_constraint
        WHERE conrelid = 'public.links'::regclass AND contype = 'u'
          AND NOT condeferrable
          AND pg_get_constraintdef(oid) = 'UNIQUE (source_url, target_url)'
    ) THEN
        ALTER TABLE public.links ADD CONSTRAINT links_directed_pair
            UNIQUE (source_url, target_url);
    END IF;
END $$;
