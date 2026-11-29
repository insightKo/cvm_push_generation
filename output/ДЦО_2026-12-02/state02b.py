# ДЦО 02.12, добавка: итог скрипта обменника — шапки и списки 101709–101743 (как state02.py); только чтение.
# Плюс проверка: ни один клиент добавки не попал и в списки 101644–101708.
import sys, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=30, autocommit=True); cur = cn.cursor()
cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("select count(*), min(START_DATE), max(FINISH_DATE) from I_PROMO (nolock) where ID_PROMO between 101709 and 101743 and ID_COMPANY = 1")
print("шапок", cur.fetchone())
cur.execute("""select ID_PROMO, N0 = count(distinct case when CONTROL_GROUP = 0 then ID_CONTACT end), N1 = count(distinct case when CONTROL_GROUP = 1 then ID_CONTACT end)
               from I_PROMO_OFFER (nolock) where ID_PROMO between 101709 and 101743 and ID_COMPANY = 1 and ID_ORGANIZATION = 1 group by ID_PROMO order by ID_PROMO""")
rs = cur.fetchall()
print("списков", len(rs), "ЦГ", sum(r[1] for r in rs), "КГ", sum(r[2] for r in rs))
# один проход (ревью sql-senior 30.11): клиенты сразу в первых 65 и в добавке; строки первых 65 — сверка с 1 716 961
cur.execute("""select sum(case when mn <= 101708 and mx >= 101709 then 1 else 0 end), sum(n65)
               from (select ID_CONTACT, mn = min(ID_PROMO), mx = max(ID_PROMO), n65 = count(case when ID_PROMO <= 101708 then 1 end)
                     from I_PROMO_OFFER (nolock) where ID_PROMO between 101644 and 101743 and ID_COMPANY = 1 group by ID_CONTACT) t""")
print("пересечение с 101644–101708, строк первых 65 (эталон 1 716 961)", cur.fetchone())
for r in rs: print("L", r[0], r[1], r[2])
