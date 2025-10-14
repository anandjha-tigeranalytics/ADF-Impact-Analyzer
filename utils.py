import re
from typing import Set
try:
    from sqlglot import parse_one, expressions
    HAVE_SQLGLOT = True
except Exception:
    HAVE_SQLGLOT = False

IDENT_RE = re.compile(r"[A-Za-z0-9_]+")

def extract_table_names_from_sql(sql: str) -> Set[str]:
    sql = (sql or '')
    tables = set()
    if not sql.strip():
        return tables
    if HAVE_SQLGLOT:
        try:
            ast = parse_one(sql)
            for table in ast.find_all(expressions.Table):
                tables.add(table.sql(dialect=''))
            return tables
        except Exception:
            pass
    for m in re.finditer(r"([A-Za-z0-9_]+\.[A-Za-z0-9_]+)|([A-Za-z0-9_]+)", sql):
        cand = m.group(0)
        if cand.upper() in {'SELECT','FROM','WHERE','JOIN','ON','AS','AND','OR','IN','GROUP','BY','ORDER','LIMIT'}:
            continue
        if IDENT_RE.fullmatch(cand):
            tables.add(cand)
    return tables

def extract_column_names_from_sql(sql: str) -> Set[str]:
    sql = (sql or '')
    cols = set()
    if HAVE_SQLGLOT:
        try:
            ast = parse_one(sql)
            for col in ast.find_all(expressions.Column):
                cols.add(col.sql(dialect=''))
            return cols
        except Exception:
            pass
    m = re.search(r"select(.*?)from", sql, flags=re.I|re.S)
    if not m:
        return cols
    select_segment = m.group(1)
    for part in select_segment.split(','):
        part = re.sub(r"\(.*?\)","", part)
        part = re.sub(r"\s+as\s+.*$","", part, flags=re.I)
        part = part.strip()
        mm = IDENT_RE.search(part)
        if mm:
            cols.add(mm.group(0))
    return cols
