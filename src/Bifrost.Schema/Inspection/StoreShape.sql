WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1),
tables AS (SELECT c.* FROM pg_class c JOIN ns ON ns.oid = c.relnamespace),
facts(fact) AS (
 SELECT jsonb_build_array('relation', relname, relkind, relpersistence, relrowsecurity, relforcerowsecurity)
 FROM tables
 UNION ALL
 SELECT jsonb_build_array('column', t.relname, row_number() OVER (PARTITION BY t.oid ORDER BY a.attnum), a.attname, format_type(a.atttypid,a.atttypmod), a.attnotnull,
     a.attidentity, a.attgenerated, a.attcollation::regcollation::text, pg_get_expr(d.adbin,d.adrelid))
 FROM tables t JOIN pg_attribute a ON a.attrelid=t.oid
 LEFT JOIN pg_attrdef d ON d.adrelid=t.oid AND d.adnum=a.attnum
 WHERE t.relkind IN ('r','p') AND a.attnum>0 AND NOT a.attisdropped
 UNION ALL
 SELECT jsonb_build_array('view', t.relname, t.reloptions, pg_get_viewdef(t.oid, false))
 FROM tables t WHERE t.relkind = 'v'
 UNION ALL
 SELECT jsonb_build_array('constraint', t.relname, c.conname, pg_get_constraintdef(c.oid), c.convalidated)
 FROM tables t JOIN pg_constraint c ON c.conrelid=t.oid WHERE c.contype <> 'n'
 UNION ALL
 SELECT jsonb_build_array('index', pg_get_indexdef(i.indexrelid), i.indisvalid, i.indisready)
 FROM tables t JOIN pg_index i ON i.indexrelid=t.oid
 UNION ALL
 SELECT jsonb_build_array('trigger', t.relname, g.tgenabled, pg_get_triggerdef(g.oid))
 FROM tables t JOIN pg_trigger g ON g.tgrelid=t.oid WHERE NOT g.tgisinternal
 UNION ALL
 SELECT jsonb_build_array('sequence', t.relname, s.seqstart, s.seqincrement, s.seqmin, s.seqmax, s.seqcache, s.seqcycle)
 FROM tables t JOIN pg_sequence s ON s.seqrelid=t.oid
 UNION ALL
 SELECT jsonb_build_array('routine', replace(pg_get_functiondef(p.oid), E'\r\n', E'\n'),
     EXISTS(SELECT 1 FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
            WHERE acl.grantee=0 AND acl.privilege_type='EXECUTE'))
 FROM pg_proc p JOIN ns ON ns.oid=p.pronamespace
 UNION ALL
 SELECT jsonb_build_array('policy', t.relname, p.polname, p.polcmd, pg_get_expr(p.polqual,p.polrelid),
    pg_get_expr(p.polwithcheck,p.polrelid))
 FROM tables t JOIN pg_policy p ON p.polrelid=t.oid
)
SELECT encode(sha256(convert_to(coalesce(string_agg(fact::text,E'\n' ORDER BY fact::text COLLATE "C"),''),'UTF8')),'hex')
FROM facts
