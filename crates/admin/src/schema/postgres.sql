WITH owned AS (
    SELECT c.oid, c.relname, c.relkind, c.relpersistence
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=$1 AND left(c.relname,7)='raddle_' AND c.relkind IN ('r','p')
)
SELECT relname::text AS table_name, 'table'::text AS kind, relname::text AS name,
       0::bigint AS ordinal,
       jsonb_build_object('kind',relkind::text,'persistence',relpersistence::text,
                          'partition_key',pg_get_partkeydef(oid))::text AS definition
FROM owned
UNION ALL
SELECT o.relname,'column',a.attname,a.attnum::bigint,
       jsonb_build_object('type',format_type(a.atttypid,a.atttypmod),'not_null',a.attnotnull,
                          'identity',a.attidentity::text,'generated',a.attgenerated::text,
                          'collation',col.collname,'default',pg_get_expr(d.adbin,d.adrelid))::text
FROM owned o JOIN pg_attribute a ON a.attrelid=o.oid
LEFT JOIN pg_attrdef d ON d.adrelid=o.oid AND d.adnum=a.attnum
LEFT JOIN pg_collation col ON col.oid=a.attcollation
WHERE a.attnum>0 AND NOT a.attisdropped
UNION ALL
SELECT o.relname,'constraint',c.conname,0,pg_get_constraintdef(c.oid)
FROM owned o JOIN pg_constraint c ON c.conrelid=o.oid
UNION ALL
SELECT o.relname,'index',c.relname,0,
       jsonb_build_object('ddl',pg_get_indexdef(i.indexrelid),'valid',i.indisvalid)::text
FROM owned o JOIN pg_index i ON i.indrelid=o.oid JOIN pg_class c ON c.oid=i.indexrelid
UNION ALL
SELECT o.relname,'trigger',t.tgname,0,
       jsonb_build_object('ddl',pg_get_triggerdef(t.oid),'enabled',t.tgenabled::text)::text
FROM owned o JOIN pg_trigger t ON t.tgrelid=o.oid WHERE NOT t.tgisinternal
LIMIT 4097
