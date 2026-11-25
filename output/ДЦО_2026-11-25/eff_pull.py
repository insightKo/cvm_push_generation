# Ревью sql-senior 24.11 (круг 1): правки 1–7 внесены — колоночные #temp, один проход по чекам, фрод при вставке, RECOMPILE.
# Копия output/ДЦО_2026-11-25/eff_pull.py с правками sql-senior (25.11.2026). Меняется только текст SQL; Python — как в оригинале.
# Результат по строкам совпадает с оригиналом (ТО суммируется точно и пишется в float, отличие — только последние знаки float).
import sys, csv, time, pathlib, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings

W = pathlib.Path("/tmp/dco2511"); W.mkdir(exist_ok=True)
DATES = [("2026-10-30", 101476, 101496), ("2026-11-11", 101497, 101522), ("2026-11-18", 101579, 101643)]
s = Settings.from_env()
cn = pyodbc.connect(s.connection_string(), timeout=30, autocommit=True); cn.timeout = 1800
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")

SQL = """
SET NOCOUNT ON;
DECLARE @d date = CAST(? AS date), @lo int = ?, @hi int = ?;
DECLARE @f date = DATEADD(day, -28, @d), @t date = DATEADD(day, 3, @d);

-- список: клиент x акция, CG (обе метки — ЦГ, как HAS_TG/HAS_CG в CVM_EFFECT_PROC), фрод — сразу при вставке (без UPDATE по колоночной)
DROP TABLE IF EXISTS #o;
CREATE TABLE #o (ID_PROMO int NOT NULL, ID_CONTACT int NOT NULL, CG tinyint NOT NULL, FRAUD tinyint NOT NULL);
CREATE CLUSTERED COLUMNSTORE INDEX cci_o ON #o;
INSERT INTO #o WITH (TABLOCK) (ID_PROMO, ID_CONTACT, CG, FRAUD)
SELECT o.ID_PROMO, o.ID_CONTACT
     , MIN(CAST(o.CONTROL_GROUP AS tinyint))
     , MAX(CASE WHEN f.ID_CONTACT IS NULL THEN 0 ELSE 1 END)
FROM dbo.I_PROMO_OFFER AS o (nolock)
LEFT JOIN dbo.I_FRAUD_CONTACT AS f (nolock) ON f.ID_COMPANY = 1 AND f.ID_CONTACT = o.ID_CONTACT
WHERE o.ID_PROMO BETWEEN @lo AND @hi AND o.ID_COMPANY = 1
  AND o.ID_CONTACT IS NOT NULL                                   -- как CVM_EFFECT_PROC.sql:1201; иначе Msg 515 в NOT NULL
GROUP BY o.ID_PROMO, o.ID_CONTACT
OPTION (RECOMPILE);                                              -- @lo/@hi — локальные переменные: без RECOMPILE оценка вслепую

-- один проход по чекам: день клиента (оба канала в одной строке) -> клиент; #cd и COUNT(DISTINCT) не нужны
DROP TABLE IF EXISTS #a;
CREATE TABLE #a (ID_CONTACT int NOT NULL, TO_D float NOT NULL, TO_D1 float NOT NULL, BUY_D int NOT NULL, TO_POST float NOT NULL
               , TO_PRE float NOT NULL, DAYS_PRE int NOT NULL, REC_PRE int NULL, TO_WD float NOT NULL, MAXN int NOT NULL);
CREATE CLUSTERED COLUMNSTORE INDEX cci_a ON #a;
INSERT INTO #a WITH (TABLOCK) (ID_CONTACT, TO_D, TO_D1, BUY_D, TO_POST, TO_PRE, DAYS_PRE, REC_PRE, TO_WD, MAXN)
SELECT x.ID_CONTACT
     , SUM(CASE WHEN x.DATA = @d THEN x.TO_RUB ELSE 0 END)
     , SUM(CASE WHEN x.DATA = @d THEN x.TO1 ELSE 0 END)
     , MAX(CASE WHEN x.DATA = @d THEN 1 ELSE 0 END)
     , SUM(CASE WHEN x.DATA > @d THEN x.TO_RUB ELSE 0 END)
     , SUM(CASE WHEN x.DATA < @d THEN x.TO_RUB ELSE 0 END)
     , SUM(CASE WHEN x.DATA < @d THEN 1 ELSE 0 END)                                   -- строка x = день клиента
     , DATEDIFF(day, MAX(CASE WHEN x.DATA < @d THEN x.DATA END), @d)                   -- 1..28, NULL — покупок «до» нет
     , SUM(CASE WHEN x.DATA < @d AND DATEDIFF(day, x.DATA, @d) % 7 = 0 THEN x.TO_RUB ELSE 0 END)   -- d-7, -14, -21, -28
     , MAX(CASE WHEN x.N1 >= x.N3 THEN x.N1 ELSE x.N3 END)                              -- чеков за день в канале, как #ce_chd
FROM (SELECT c.ID_CONTACT, c.DATA
           , TO_RUB = SUM(ISNULL(c.COST_DISCOUNT, 0) + ISNULL(c.DISCOUNT, 0))
           , TO1    = SUM(CASE WHEN c.ID_ORGANIZATION = 1 THEN ISNULL(c.COST_DISCOUNT, 0) + ISNULL(c.DISCOUNT, 0) ELSE 0 END)
           , N1     = SUM(CASE WHEN c.ID_ORGANIZATION = 1 THEN 1 ELSE 0 END)
           , N3     = SUM(CASE WHEN c.ID_ORGANIZATION = 3 THEN 1 ELSE 0 END)
      FROM dbo.I_CHECKHEADER AS c (nolock)
      WHERE c.ID_COMPANY = 1 AND c.ID_ORGANIZATION IN (1, 3) AND c.DATA >= @f AND c.DATA <= @t
        AND EXISTS (SELECT 1 FROM #o AS k WHERE k.ID_CONTACT = c.ID_CONTACT)
      GROUP BY c.ID_CONTACT, c.DATA) AS x
GROUP BY x.ID_CONTACT
OPTION (RECOMPILE, MAX_GRANT_PERCENT = 10);

SELECT o.ID_PROMO, o.ID_CONTACT, o.CG, o.FRAUD
     , ISNULL(a.TO_D, 0), ISNULL(a.TO_D1, 0), ISNULL(a.BUY_D, 0), ISNULL(a.TO_POST, 0), ISNULL(a.TO_PRE, 0)
     , ISNULL(a.DAYS_PRE, 0), a.REC_PRE, ISNULL(a.TO_WD, 0), ISNULL(a.MAXN, 0)
FROM #o AS o
LEFT JOIN #a AS a ON a.ID_CONTACT = o.ID_CONTACT
OPTION (MAX_GRANT_PERCENT = 10);
"""

for d, lo, hi in DATES:
    t0 = time.time()
    f = W / f"eff_{d}.csv"
    if f.exists():
        print(d, "уже есть", flush=True); continue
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
    print(d, lo, hi, "строк", n, "сек", round(time.time() - t0), flush=True)
print("DONE", flush=True)
