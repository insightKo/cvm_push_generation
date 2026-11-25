# ДЦО ср 25.11.2026 — аудитория и признаки клиента для раздачи (только чтение mci_model; файлы клиентов — на ru, /tmp/dco2511).
# 1) Кластер последнего готового присвоения офлайна — как cl_contacts.py 17.11 (ревью sql-senior).
# Ревью sql-senior 24.11 (узкое, блоки 2–3): правки 1–3, 5, 6 внесены.
# 2) Ритм покупок: за 28 дней до 25.11 (28.10–24.11) — дней с покупкой, давность, ТО до скидки; каналы 1 и 3; один проход по чекам.
# 3) Получатели пуша 25.11 из других акций (101573 «кофе с собой», кластер 8) — в ЦГ I_PROMO_OFFER; им ДЦО не шлём (один наш пуш в день).
# 4) duckdb: снимок конструктора (org 1, пуш и приложение, ЦФО/СЗФО, сегмент) + кластер + ритм.
import sys, csv, time, json, pathlib, pyodbc, duckdb
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
t0 = time.time(); W = pathlib.Path("/tmp/dco2511"); W.mkdir(exist_ok=True)
s = Settings.from_env()
cn = pyodbc.connect(s.connection_string(), timeout=30, autocommit=True); cn.timeout = 1800
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")


def dump(sql, fn, *a):
    cur.execute(sql, *a)
    while cur.description is None and cur.nextset():
        pass
    n = 0
    with open(W / fn, "w", newline="") as fh:
        wr = csv.writer(fh)
        while True:
            rs = cur.fetchmany(200000)
            if not rs: break
            wr.writerows(rs); n += len(rs)
    print(fn, n, round(time.time() - t0), flush=True)
    return n


# 1. кластеры
cur.execute("""
set nocount on;
declare @cl_log_max int = (select max(ID) from I_CLUSTER_ASSIGN_LOG (nolock));
select top (1) LOG_MAX = @cl_log_max, l.REFERENCE_DATE, l.MODEL_VERSION, l.ROWS_
from I_CLUSTER_ASSIGN_LOG as l (nolock)
where l.ID_ORGANIZATION = 1 and l.STATUS = 'OK'
	and not exists (select 1 from I_CLUSTER_ASSIGN_LOG as r (nolock)
					where r.ID_ORGANIZATION = l.ID_ORGANIZATION and r.REFERENCE_DATE = l.REFERENCE_DATE
						and r.MODEL_VERSION = l.MODEL_VERSION and r.STATUS = 'RUN' and r.ID > l.ID)
order by l.REFERENCE_DATE desc, l.ID desc;""")
log_max, cl_date, cl_ver, rows_ = cur.fetchone()
print("присвоение", cl_date, cl_ver, rows_, flush=True)
n = dump("""select ID_CONTACT, CLUSTER_DETAIL from I_CLUSTER_CONTACT (nolock)
            where ID_ORGANIZATION = 1 and REFERENCE_DATE = cast(? as date) and MODEL_VERSION = cast(? as varchar(32))
            option (maxdop 4);""", "cl.csv", str(cl_date), cl_ver)
cur.execute("""select n = count(*) from I_CLUSTER_ASSIGN_LOG (nolock)
               where ID_ORGANIZATION = 1 and REFERENCE_DATE = cast(? as date) and MODEL_VERSION = cast(? as varchar(32)) and ID > ?""",
            str(cl_date), cl_ver, log_max)
if cur.fetchone()[0] or (rows_ is not None and n != int(rows_)):
    print("СТОП: присвоение менялось во время чтения или прочитано не всё", n, rows_, flush=True); sys.exit(1)

# 2. ритм покупок за 28 дней до 25.11
dump("""
SET NOCOUNT ON;
DECLARE @f date = '2026-10-28', @t date = '2026-11-24';
DROP TABLE IF EXISTS #r;
CREATE TABLE #r (ID_CONTACT int NOT NULL, DAYS_PRE int NOT NULL, REC_PRE int NOT NULL, TO_PRE float NOT NULL);
CREATE CLUSTERED COLUMNSTORE INDEX cci_r ON #r;
INSERT INTO #r WITH (TABLOCK) (ID_CONTACT, DAYS_PRE, REC_PRE, TO_PRE)
SELECT x.ID_CONTACT
     , COUNT(*)                                                              -- строка x = день клиента
     , DATEDIFF(day, MAX(x.DATA), CAST('2026-11-25' AS date))
     , SUM(x.TO_RUB)
FROM (SELECT c.ID_CONTACT, c.DATA, TO_RUB = SUM(ISNULL(c.COST_DISCOUNT, 0) + ISNULL(c.DISCOUNT, 0))
      FROM dbo.I_CHECKHEADER AS c (nolock)
      WHERE c.ID_COMPANY = 1 AND c.ID_ORGANIZATION IN (1, 3) AND c.DATA >= @f AND c.DATA <= @t
        AND c.ID_CONTACT IS NOT NULL AND c.ID_CONTACT <> 0
      GROUP BY c.ID_CONTACT, c.DATA) AS x
GROUP BY x.ID_CONTACT
OPTION (RECOMPILE, MAX_GRANT_PERCENT = 10);
SELECT ID_CONTACT, DAYS_PRE, REC_PRE, TO_PRE FROM #r;""", "rhythm.csv")
cur.execute("""select max(DATA) from dbo.I_CHECKHEADER (nolock)
               where DATA >= CAST('2026-11-20' AS date) and ID_COMPANY = 1 and ID_ORGANIZATION = 1""")
print("последний день чеков", cur.fetchone()[0], flush=True)

# 3. пуш 25.11 из других акций
dump("""select distinct ID_CONTACT from dbo.I_PROMO_OFFER (nolock)
        where ID_PROMO = 101573 and ID_COMPANY = 1 and CONTROL_GROUP = 0 and ID_CONTACT IS NOT NULL""", "busy25.csv")

# 4. сборка
con = duckdb.connect(str(W / "aud.duckdb"))
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute(f"CREATE OR REPLACE TABLE clr AS SELECT * FROM read_csv('{W}/cl.csv', header=false, columns={{'id_contact':'INTEGER','c':'TINYINT'}})")
con.execute("CREATE OR REPLACE TABLE cl AS SELECT id_contact, min(c) AS cl FROM clr GROUP BY 1")
con.execute(f"""CREATE OR REPLACE TABLE rh AS SELECT * FROM read_csv('{W}/rhythm.csv', header=false,
               columns={{'id_contact':'INTEGER','days_pre':'INTEGER','rec_pre':'INTEGER','to_pre':'DOUBLE'}})""")
con.execute(f"CREATE OR REPLACE TABLE busy AS SELECT DISTINCT * FROM read_csv('{W}/busy25.csv', header=false, columns={{'id_contact':'INTEGER'}})")
sql = open("/srv/cvm_api/sql/dco/district_cities.sql", encoding="utf-8").read()
cur.execute("\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")))
cities = {1: [], 2: []}
for cid, did in cur.fetchall():
    if int(did) in cities: cities[int(did)].append(int(cid))
c1 = ",".join(map(str, cities[1])); c2 = ",".join(map(str, cities[2]))
snap = json.load(open("/srv/cvm_api/data/contact_bi/current.json"))["file"]
con.execute(f"ATTACH '/srv/cvm_api/data/contact_bi/{snap}' AS s (READ_ONLY)")
con.execute(f"""CREATE OR REPLACE TABLE e AS
    SELECT c.ckey, (c.ckey & 4294967295)::INT AS id_contact, c.k_segment AS seg,
           CASE WHEN c.k_city IN ({c1}) THEN 'ЦФО' ELSE 'СЗФО' END AS d, coalesce(cl.cl, 0) AS cl,
           coalesce(rh.days_pre, 0) AS days_pre, rh.rec_pre, coalesce(rh.to_pre, 0) AS to_pre,
           (busy.id_contact IS NOT NULL) AS busy
    FROM s.c AS c
    LEFT JOIN cl ON cl.id_contact = (c.ckey & 4294967295)::INT
    LEFT JOIN rh ON rh.id_contact = (c.ckey & 4294967295)::INT
    LEFT JOIN busy ON busy.id_contact = (c.ckey & 4294967295)::INT
    WHERE c.org = 1 AND c.k_push_app = 1 AND c.k_city IN ({c1},{c2})""")
print("снимок", snap, flush=True)
for r in con.execute("""SELECT seg, count(*), count(*) FILTER (WHERE cl > 0), count(*) FILTER (WHERE busy),
                               count(*) FILTER (WHERE days_pre > 0) FROM e GROUP BY 1 ORDER BY 1""").fetchall():
    print("сегмент", *r, flush=True)
print("DONE", round(time.time() - t0), flush=True)
