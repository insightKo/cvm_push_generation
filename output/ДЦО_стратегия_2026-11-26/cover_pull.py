# Охват «свои товары ДЦО»: сколько разных товаров из действующих на 25.11 ДЦО (1 784 товара — уникальные ID_PRODUCT строк cand25e.tsv) каждый клиент базы рассылки ДЦО
# (списки 18.11, 101579–101643: Активные/Новые с пушем и приложением, ЦФО/СЗФО) покупал за 6 недель до 25.11 (14.10–24.11).
# Только чтение. Шаблон — prod_pull.py (ревью sql-senior 26.11). Результат /tmp/dco2511/cover25.csv: ID_CONTACT, N_PROD, N_CHECKS.
import sys, csv, time, pathlib, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
W = pathlib.Path("/tmp/dco2511")
PRODS = []   # ID_PRODUCT действующих ДЦО — подставляется при сборке запуска

SQL = """
SET NOCOUNT ON;
DECLARE @d date = '20261125';
DECLARE @f date = DATEADD(day, -42, @d), @t date = DATEADD(day, -1, @d);

DROP TABLE IF EXISTS #o;
CREATE TABLE #o (ID_CONTACT int NOT NULL);
INSERT INTO #o WITH (TABLOCK) (ID_CONTACT)
SELECT DISTINCT o.ID_CONTACT
FROM dbo.I_PROMO_OFFER AS o (nolock)
WHERE o.ID_PROMO BETWEEN 101579 AND 101643 AND o.ID_COMPANY = 1 AND o.ID_CONTACT IS NOT NULL;
CREATE CLUSTERED COLUMNSTORE INDEX cx_o ON #o;

SELECT d.ID_CONTACT, N_PROD = COUNT(DISTINCT d.ID_KEY), N_CHECKS = SUM(d.CHECKS)
FROM dbo.I_CLIENT_ITEM_KEY_DAY AS d (nolock)
JOIN #p AS p ON p.ID_KEY = d.ID_KEY
JOIN #o AS o ON o.ID_CONTACT = d.ID_CONTACT
WHERE d.DATA >= @f AND d.DATA <= @t AND d.ID_COMPANY = 1 AND d.KEY_TYPE <= 1
GROUP BY d.ID_CONTACT
OPTION (RECOMPILE, MAX_GRANT_PERCENT = 10);
"""

cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=30, autocommit=True); cn.timeout = 2400
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
f = W / "cover25.csv"
if f.exists():
    print("уже есть"); raise SystemExit
cur.execute("DROP TABLE IF EXISTS #p; CREATE TABLE #p (ID_KEY bigint NOT NULL PRIMARY KEY);")
cur.fast_executemany = True
cur.executemany("INSERT INTO #p (ID_KEY) VALUES (?)", [(p,) for p in sorted(set(PRODS))])
t0 = time.time(); cur.execute(SQL)
while cur.description is None and cur.nextset():
    pass
n = 0; tmp = f.with_suffix(".tmp")
with open(tmp, "w", newline="") as fh:
    wr = csv.writer(fh)
    while True:
        rs = cur.fetchmany(200000)
        if not rs: break
        wr.writerows(rs); n += len(rs)
tmp.rename(f)
print("строк", n, "сек", round(time.time() - t0), flush=True)
print("DONE", flush=True)
