# После выкладки 26.11: читает ли CVM_PORTAL базу списков, сняты ли шапки ДЦО 25.11 (только чтение).
import sys, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 90
cur = cn.cursor()
cur.execute("select name, modify_date from sys.servers where name like N'CVM_PORTAL%'"); print("== servers", [list(r) for r in cur.fetchall()])
try:
    cur.execute("select * from openquery(CVM_PORTAL, 'select count(*)::int as n from lists.mci_promo')"); print("== CVM_PORTAL читает, новых списков", cur.fetchone()[0])
except Exception as ex:
    print("== CVM_PORTAL ошибка:", str(ex)[:300])
cur.execute("select count(*) from I_PROMO (nolock) where ID_PROMO between 101644 and 101691"); print("== I_PROMO 101644–101691 строк", cur.fetchone()[0])
