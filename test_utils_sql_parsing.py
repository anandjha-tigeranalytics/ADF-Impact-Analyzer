from adf_impact_analyzer.utils import extract_table_names_from_sql, extract_column_names_from_sql

def test_simple_tables():
    sql = 'SELECT id, name FROM dbo.customer c JOIN sales s ON s.cust = c.id'
    tables = extract_table_names_from_sql(sql)
    assert 'customer' in ' '.join(tables) or 'dbo.customer' in ' '.join(tables)
    cols = extract_column_names_from_sql(sql)
    assert 'id' in cols

def test_select_alias_and_functions():
    sql = 'SELECT a.id as ID, SUM(b.amount) FROM schema.tableA a JOIN schema.tableB b ON a.id=b.aid'
    tables = extract_table_names_from_sql(sql)
    assert any('tableA' in t or 'tableB' in t for t in tables)
    cols = extract_column_names_from_sql(sql)
    assert 'id' in cols
