# Названия рассылок пушей 11.11 и 18.11 в отчёте доставки (ревью sql-senior 26.11: UNION ALL диапазонов, MAX_GRANT_PERCENT 5). Только чтение.
import sys, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 900
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("""
SELECT D = CAST('20261111' AS date), ACTION_NAME, STATUS, N = COUNT(*), C = COUNT(DISTINCT ID_CONTACT)
FROM dbo.I_PROMO_DELIVERY_REPORT (nolock)
WHERE ID_COMPANY = 1 AND ID_CHANNEL = 1 AND SEND_DT >= '20261111' AND SEND_DT < '20261112'
GROUP BY ACTION_NAME, STATUS
UNION ALL
SELECT CAST('20261118' AS date), ACTION_NAME, STATUS, COUNT(*), COUNT(DISTINCT ID_CONTACT)
FROM dbo.I_PROMO_DELIVERY_REPORT (nolock)
WHERE ID_COMPANY = 1 AND ID_CHANNEL = 1 AND SEND_DT >= '20261118' AND SEND_DT < '20261119'
GROUP BY ACTION_NAME, STATUS
OPTION (MAX_GRANT_PERCENT = 5);""")
for r in sorted(cur.fetchall(), key=lambda r: (str(r[0]), r[1], r[2])):
    print(r[0], "|", r[1], "|", r[2], "|", r[3], "|", r[4])
