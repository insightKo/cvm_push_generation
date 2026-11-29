import shutil, importlib, json, sys
print("tmp free GB", round(shutil.disk_usage("/tmp").free / 1e9, 1))
for m in ("pandas", "pyarrow", "duckdb", "numpy"):
    try: importlib.import_module(m); print(m, "есть")
    except Exception as e: print(m, "нет")
print(json.load(open("/srv/cvm_api/data/contact_bi/current.json")))
import duckdb
snap = json.load(open("/srv/cvm_api/data/contact_bi/current.json"))["file"]
con = duckdb.connect(f"/srv/cvm_api/data/contact_bi/{snap}", read_only=True)
print([r[0] for r in con.execute("select column_name from information_schema.columns where table_name='c'").fetchall() if r[0].startswith("k_")][:60])
print(con.execute("select k_segment, count(*) from c where org = 1 and k_push_app = 1 group by 1 order by 1").fetchall())
print(open("/srv/cvm_api/sql/dco/district_cities.sql").read()[:1500])
