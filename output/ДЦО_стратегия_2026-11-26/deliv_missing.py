# Пропавшие акции ДЦО 18.11 (101579–101586, 101603) в отчёте доставки 17–24.11 — по шаблону ревью sql-senior 26.11 (один диапазон, MAX_GRANT_PERCENT 5). Только чтение.
import sys, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 900
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("""
SELECT D = CAST(SEND_DT AS date), ACTION_NAME, STATUS, C = COUNT(DISTINCT ID_CONTACT)
FROM dbo.I_PROMO_DELIVERY_REPORT (nolock)
WHERE ID_COMPANY = 1 AND ID_CHANNEL = 1 AND SEND_DT >= '20261117' AND SEND_DT < '20261125'
  AND (ACTION_NAME LIKE N'10157[89]%' OR ACTION_NAME LIKE N'10158[0-6]%' OR ACTION_NAME LIKE N'101603%' OR ACTION_NAME LIKE N'%Хурм%' OR ACTION_NAME LIKE N'%Псыж%')
GROUP BY CAST(SEND_DT AS date), ACTION_NAME, STATUS
OPTION (MAX_GRANT_PERCENT = 5);""")
for r in sorted(cur.fetchall(), key=lambda r: (str(r[0]), r[1])): print(r[0], "|", r[1], "|", r[2], "|", r[3])
print("DONE")
