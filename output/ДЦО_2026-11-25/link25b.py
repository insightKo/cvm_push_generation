# CVM_PORTAL: все связанные серверы MCI и полный текст ошибки OPENQUERY (только чтение).
import sys, pyodbc, datetime
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 90
cur = cn.cursor()
cur.execute("select name, product, provider, data_source, location, provider_string, catalog, modify_date from sys.servers where is_linked = 1")
for r in cur.fetchall():
    print("== server", [x if not isinstance(x, datetime.datetime) else x.isoformat() for x in r])
cur.execute("select getdate()"); print("== MCI время", cur.fetchone()[0])
try:
    cur.execute("select * from openquery(CVM_PORTAL, 'select 1 as x')"); print("== OPENQUERY ok", cur.fetchone()[0])
except pyodbc.Error as ex:
    print("== OPENQUERY ошибка:")
    for a in ex.args:
        print("  ", str(a)[:1500])
