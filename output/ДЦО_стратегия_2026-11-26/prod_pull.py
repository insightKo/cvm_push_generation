# Ревью sql-senior 26.11 (круг 1): правки 1–3 внесены (колоночный #o, KEY_TYPE <= 2, проверка «один товар на акцию»); организации 1 и 3 вместе — как ТО в eff_pull.
# ДЦО 11.11 и 18.11 — покупка рекламируемого товара и его категории CVM клиентами списков (ЦГ и КГ):
# 28 дней до пуша и 4 дня с дня пуша. Только чтение MCI. Запуск в контейнере cvm-api на ru:
#   ssh kz 'ssh ru "docker exec -i cvm-api python -"' < prod_pull_run.py   (prod_pull_run.py = этот файл + MAP, собирает mk_run)
# Результат — /tmp/dco2511/prod_<дата>.csv: ID_PROMO, ID_CONTACT, P_PRE, P_POST, P_SUM, C_PRE, C_POST, C_SUM
# (P — товар акции, C — его категория CVM; *_PRE/POST — число чеков с ключом, *_SUM — сумма строк за 4 дня).
# Клиенты без покупок ключа в окне в выгрузку не попадают (их нули достраиваются при соединении со списком eff.duckdb).
import sys, csv, time, pathlib, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings

W = pathlib.Path("/tmp/dco2511")
DATES = [("2026-11-11", 101497, 101522), ("2026-11-18", 101579, 101643)]
MAP = []   # (дата, ID_PROMO, GOLD) — подставляется при сборке запуска

SQL_KEYS = """
SET NOCOUNT ON;
DROP TABLE IF EXISTS #m;
CREATE TABLE #m (ID_PROMO int NOT NULL, GOLD varchar(40) NOT NULL);
"""

SQL = """
SET NOCOUNT ON;
DECLARE @d date = CAST(? AS date), @lo int = ?, @hi int = ?;
DECLARE @t date = DATEADD(day, 3, @d), @f date = DATEADD(day, -28, @d);

-- ключи акций: товар формы (GOLD -> ID_PRODUCT) и его категория CVM
DROP TABLE IF EXISTS #k;
CREATE TABLE #k (ID_PROMO int NOT NULL, KEY_TYPE tinyint NOT NULL, ID_KEY bigint NOT NULL);
INSERT INTO #k (ID_PROMO, KEY_TYPE, ID_KEY)
SELECT DISTINCT m.ID_PROMO, 1, CAST(p.ID_PRODUCT AS bigint)
FROM #m AS m
JOIN dbo.I_PRODUCT AS p (nolock) ON p.ID_PRODUCT_EXTERNAL = m.GOLD + '_0' AND p.ID_COMPANY = 1;
INSERT INTO #k (ID_PROMO, KEY_TYPE, ID_KEY)
SELECT DISTINCT k.ID_PROMO, 2, CAST(c.ID_CVM_CATEGORY AS bigint)
FROM #k AS k
JOIN dbo.I_CVM_PRODUCT_CATEGORY AS c (nolock) ON c.ID_PRODUCT = k.ID_KEY AND c.HOW > 0
WHERE k.KEY_TYPE = 1;

-- списки акций даты (ЦГ и КГ — метку берём из eff.duckdb)
DROP TABLE IF EXISTS #o;
CREATE TABLE #o (ID_PROMO int NOT NULL, ID_CONTACT int NOT NULL);
INSERT INTO #o WITH (TABLOCK) (ID_PROMO, ID_CONTACT)
SELECT DISTINCT o.ID_PROMO, o.ID_CONTACT
FROM dbo.I_PROMO_OFFER AS o (nolock)
WHERE o.ID_PROMO BETWEEN @lo AND @hi AND o.ID_COMPANY = 1 AND o.ID_CONTACT IS NOT NULL
OPTION (RECOMPILE);
CREATE CLUSTERED COLUMNSTORE INDEX cx_o ON #o;

-- покупки ключей: витрина покупок клиента по дням (строка = день × организация × клиент × ключ)
SELECT o.ID_PROMO, o.ID_CONTACT
     , P_PRE  = SUM(CASE WHEN d.KEY_TYPE = 1 AND d.DATA <  @d THEN d.CHECKS ELSE 0 END)
     , P_POST = SUM(CASE WHEN d.KEY_TYPE = 1 AND d.DATA >= @d THEN d.CHECKS ELSE 0 END)
     , P_SUM  = SUM(CASE WHEN d.KEY_TYPE = 1 AND d.DATA >= @d THEN d.SUMMA  ELSE 0 END)
     , C_PRE  = SUM(CASE WHEN d.KEY_TYPE = 2 AND d.DATA <  @d THEN d.CHECKS ELSE 0 END)
     , C_POST = SUM(CASE WHEN d.KEY_TYPE = 2 AND d.DATA >= @d THEN d.CHECKS ELSE 0 END)
     , C_SUM  = SUM(CASE WHEN d.KEY_TYPE = 2 AND d.DATA >= @d THEN d.SUMMA  ELSE 0 END)
FROM dbo.I_CLIENT_ITEM_KEY_DAY AS d (nolock)
JOIN #k AS k ON k.KEY_TYPE = d.KEY_TYPE AND k.ID_KEY = d.ID_KEY
JOIN #o AS o ON o.ID_CONTACT = d.ID_CONTACT AND o.ID_PROMO = k.ID_PROMO
WHERE d.DATA >= @f AND d.DATA <= @t AND d.ID_COMPANY = 1 AND d.KEY_TYPE <= 2
GROUP BY o.ID_PROMO, o.ID_CONTACT
OPTION (RECOMPILE, MAX_GRANT_PERCENT = 10);
"""

cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=30, autocommit=True); cn.timeout = 2400
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
for d, lo, hi in DATES:
    f = W / f"prod_{d}.csv"
    if f.exists():
        print(d, "уже есть", flush=True); continue
    t0 = time.time()
    cur.execute(SQL_KEYS)
    cur.fast_executemany = True
    cur.executemany("INSERT INTO #m (ID_PROMO, GOLD) VALUES (?, ?)", [(p, g) for dd, p, g in MAP if dd == d])
    cur.execute("select count(*) from #m"); print(d, "акций с товаром", cur.fetchone()[0], flush=True)
    cur.execute("""SELECT m.ID_PROMO, COUNT(DISTINCT p.ID_PRODUCT) FROM #m AS m
LEFT JOIN dbo.I_PRODUCT AS p (nolock) ON p.ID_PRODUCT_EXTERNAL = m.GOLD + '_0' AND p.ID_COMPANY = 1
GROUP BY m.ID_PROMO HAVING COUNT(DISTINCT p.ID_PRODUCT) <> 1""")
    bad = cur.fetchall()
    if bad: raise SystemExit(f"{d}: товар акции не один: {bad}")
    cur.execute(SQL, d, lo, hi)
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
    print(d, "строк", n, "сек", round(time.time() - t0), flush=True)
print("DONE", flush=True)
