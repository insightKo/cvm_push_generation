# ДЦО 25.11: товарные данные к кандидатам (как 18.11 — enrich18, cl_read, cps_read одним заходом; только чтение, клиентов нет).
# Вход: cand25.tsv (результат cand25.sql) — вшивается base64 при запуске: mk_prod25 → prod25_run.py → docker exec cvm-api python -.
# Выход (stdout): E<TAB>строка кандидата + id_product, cat5name, price2w, shops2w, in_sale, buy_wk, buy_wk_max (снимок товаров портала);
#                 S<TAB>json — журнал присвоения, справочник и I_CLUSTER_CATEGORY_SCORE (офлайн); P<TAB> — I_CLUSTER_PRODUCT_SCORE по товарам кандидатов.
import sys, csv, io, json, base64, decimal, datetime, duckdb, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
rows = list(csv.reader(io.StringIO(base64.b64decode(B).decode("utf-8")), delimiter="\t"))  # noqa: F821 (B вшивается)
head, rows = rows[0], rows[1:]
cur_p = json.load(open("/srv/cvm_api/data/products/current.json"))
print("снимок товаров", cur_p, file=sys.stderr)
con = duckdb.connect("/srv/cvm_api/data/products/" + cur_p["file"], read_only=True)
con.execute("create temp table s (sku varchar)")
con.executemany("insert into s values (?)", [(r[1],) for r in rows])
res = con.execute("""
 select s.sku, d.ID_PRODUCT, d.N5, a.PRICE2W, a.SHOPS2W, a.IN_SALE,
   (select avg(w.CONTACTS) from activity_week w where w.ID_PRODUCT = d.ID_PRODUCT) as BUY_WK,
   (select max(w.CONTACTS) from activity_week w where w.ID_PRODUCT = d.ID_PRODUCT) as BUY_WK_MAX
 from s left join dict d on d.EXT = s.sku || '_0' left join activity a on a.ID_PRODUCT = d.ID_PRODUCT""").fetchall()
m = {r[0]: r[1:] for r in res}
out = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
out.writerow(["E"] + head + ["id_product", "cat5name", "price2w", "shops2w", "in_sale", "buy_wk", "buy_wk_max"])
ids = set()
for r in rows:
    x = m.get(r[1], (None,) * 7)
    if x[0] is not None:
        ids.add(int(x[0]))
    out.writerow(["E"] + r + [("" if v is None else (round(v) if isinstance(v, float) else v)) for v in x])

try:
    cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 120
except Exception as ex:
    print("MCI недоступна — только снимок товаров:", str(ex)[:120], file=sys.stderr); sys.exit(0)
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")


def cv(v):
    if isinstance(v, decimal.Decimal): return float(v)
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    return v


def dump(t, sql, *a, lim=20000):
    cur.execute(sql, *a); cols = [d[0] for d in cur.description]; n = 0
    while n < lim:
        rs = cur.fetchmany(5000)
        if not rs: break
        for r in rs:
            d = {"t": t}; d.update({c: cv(v) for c, v in zip(cols, r)}); print("S\t" + json.dumps(d, ensure_ascii=False)); n += 1


dump("log", "select top 8 ID, ID_ORGANIZATION, REFERENCE_DATE, MODEL_VERSION, STATUS from dbo.I_CLUSTER_ASSIGN_LOG (nolock) order by ID desc")
dump("dict", "select top 200 * from dbo.I_CLUSTER_DICT (nolock)")
dump("score", """select CLUSTER, CLUSTER_NAME, ID_CVM_CATEGORY, ID_CVM_GROUP, CATEGORY_NAME, FREQ_INDEX, CHECK_INDEX, FREQ_INDEX_LO, CHECK_INDEX_LO,
 FREQ_RANK, CHECK_RANK, CONTACTS, CHECKS, C_ALL, MODEL_VERSION, CLUSTER_DATE, DATE_FROM, DATE_TO, CALC_DT
 from dbo.I_CLUSTER_CATEGORY_SCORE (nolock) where ID_COMPANY = 1 and ID_ORGANIZATION = 1""")
dump("maxpromo", "select max(ID_PROMO) as MAX_PROMO from dbo.I_PROMO (nolock) where ID_PROMO < 500000")
cur.execute("""select p.CLUSTER, p.ID_PRODUCT, p.ID_CVM_CATEGORY, p.CONTACTS, p.CHECKS, p.C_ALL, p.FREQ_INDEX, p.FREQ_INDEX_LO
 from dbo.I_CLUSTER_PRODUCT_SCORE as p (nolock)
 join (select distinct ID_PRODUCT = try_cast(value as bigint) from string_split(cast(? as nvarchar(max)), N',')) as i on i.ID_PRODUCT = p.ID_PRODUCT
 where p.ID_COMPANY = 1 and p.ID_ORGANIZATION = 1""", ",".join(map(str, sorted(ids))))
n = 0
while True:
    rs = cur.fetchmany(5000)
    if not rs: break
    for r in rs:
        print("P\t" + "\t".join("" if v is None else str(v) for v in r)); n += 1
print("товаров", len(ids), "строк P", n, file=sys.stderr)
