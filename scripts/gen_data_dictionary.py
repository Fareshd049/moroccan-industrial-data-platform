"""Generate docs/data_dictionary.md catalogue sections from the live warehouse (read-only queries).

Run inside the Airflow scheduler container (prints Markdown to stdout):
    docker compose exec -T airflow-scheduler bash -c "cd /opt/platform && python -" \
        < scripts/gen_data_dictionary.py > catalogue.md
"""

import psycopg2

from miop.common.config import get_settings

SCHEMAS = ("warehouse", "marts", "bi", "audit")

s = get_settings().warehouse
conn = psycopg2.connect(**s.dsn_kwargs())
conn.set_session(readonly=True)
cur = conn.cursor()

cur.execute(
    """
    select c.table_schema, c.table_name, c.column_name, c.data_type, c.is_nullable,
           pg_catalog.col_description(format('%%I.%%I', c.table_schema, c.table_name)::regclass, c.ordinal_position),
           (select string_agg(tc.constraint_type, ',' order by tc.constraint_type)
              from information_schema.key_column_usage k
              join information_schema.table_constraints tc
                on tc.constraint_name = k.constraint_name and tc.table_schema = k.table_schema
             where k.table_schema = c.table_schema and k.table_name = c.table_name and k.column_name = c.column_name)
      from information_schema.columns c
     where c.table_schema = any(%s)
     order by c.table_schema, c.table_name, c.ordinal_position
    """,
    (list(SCHEMAS),),
)
cols = cur.fetchall()

cur.execute(
    """
    select n.nspname, c.relname, c.relkind, obj_description(c.oid), coalesce(s.n_live_tup, 0)
      from pg_class c join pg_namespace n on n.oid = c.relnamespace
      left join pg_stat_user_tables s on s.relid = c.oid
     where n.nspname = any(%s) and c.relkind in ('r', 'v', 'm')
    """,
    (list(SCHEMAS),),
)
meta = {(r[0], r[1]): r[2:] for r in cur.fetchall()}

exact: dict[tuple[str, str], int] = {}
for (schema, table), (kind, _, _) in meta.items():
    if kind == "r" and schema in ("warehouse", "marts"):
        cur.execute(f'select count(*) from "{schema}"."{table}"')
        exact[(schema, table)] = cur.fetchone()[0]

current = None
for schema, table, col, dtype, nullable, comment, cons in cols:
    if (schema, table) != current:
        current = (schema, table)
        kind, tcomment, _ = meta.get(current, ("?", None, 0))
        kind_txt = {"r": "table", "v": "view", "m": "materialized view"}.get(kind, kind)
        rows = f", {exact[current]:,} rows" if current in exact else ""
        print(f"\n#### `{schema}.{table}` ({kind_txt}{rows})\n")
        if tcomment:
            print(f"{tcomment}\n")
        print("| Column | Type | Null | Key | Description |\n|---|---|---|---|---|")
    key = (cons or "").replace("PRIMARY KEY", "PK").replace("FOREIGN KEY", "FK").replace("UNIQUE", "UQ")
    print(f"| `{col}` | {dtype} | {'yes' if nullable == 'YES' else 'no'} | {key} | {comment or ''} |")
