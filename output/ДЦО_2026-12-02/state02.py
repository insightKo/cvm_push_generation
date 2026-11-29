# ДЦО 02.12: итог скрипта обменника — шапки и списки 101644–101708 (сводка из самого скрипта, ревью sql-senior 18.11); только чтение.
import sys, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=30, autocommit=True); cur = cn.cursor()
cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("select count(*), min(START_DATE), max(FINISH_DATE) from I_PROMO (nolock) where ID_PROMO between 101644 and 101708 and ID_COMPANY = 1")
print("шапок", cur.fetchone())
cur.execute("""select ID_PROMO, N0 = count(distinct case when CONTROL_GROUP = 0 then ID_CONTACT end), N1 = count(distinct case when CONTROL_GROUP = 1 then ID_CONTACT end)
               from I_PROMO_OFFER (nolock) where ID_PROMO between 101644 and 101708 and ID_COMPANY = 1 and ID_ORGANIZATION = 1 group by ID_PROMO order by ID_PROMO""")
rs = cur.fetchall()
print("списков", len(rs), "ЦГ", sum(r[1] for r in rs), "КГ", sum(r[2] for r in rs))
for r in rs: print("L", r[0], r[1], r[2])
