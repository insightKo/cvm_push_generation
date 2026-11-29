# ДЦО 02.12, добавка: снять 101726 (Нескафе Раф — растворимый кофе 3в1 не промотируем, dixy-rules) и раздать её клиентов
# по их следующему своему товару среди остальных 34 акций добавки (то же правило выбора). Без запросов к MCI — duckdb /tmp/dco0212b.
import duckdb, shutil, pathlib
W = pathlib.Path("/tmp/dco0212b")
con = duckdb.connect(str(W / "b.duckdb"))
con.execute("SET memory_limit='3GB'; SET threads=2")
if not (W / "dco02b_v1.csv").exists():
    shutil.copy(W / "dco02b.csv", W / "dco02b_v1.csv")
con.execute("""CREATE OR REPLACE TABLE pick3 AS
    SELECT b.id_contact, x.num, b.checks
    FROM b JOIN e ON e.id_contact = b.id_contact
    JOIN cu ON cu.id_product = b.id_product AND cu.d = e.d
    JOIN x ON x.num = cu.num
    WHERE x.num <> 101726 AND b.id_contact NOT IN (SELECT id_contact FROM f65)
    QUALIFY row_number() OVER (PARTITION BY b.id_contact
             ORDER BY b.checks DESC, CASE WHEN x.typ = 'C' THEN x.disc / 2.0 ELSE x.disc END DESC, b.last_data DESC, x.k) = 1""")
was = con.execute("SELECT count(*) FROM pick2 WHERE num = 101726").fetchone()[0]
moved = con.execute("SELECT count(*) FROM pick2 p JOIN pick3 q USING (id_contact) WHERE p.num = 101726").fetchone()[0]
same = con.execute("SELECT count(*) FROM pick2 p JOIN pick3 q USING (id_contact) WHERE p.num <> 101726 AND p.num <> q.num").fetchone()[0]
tot = con.execute("SELECT count(*), count(DISTINCT id_contact) FROM pick3").fetchone()
print("было у 101726", was, "переданы другим акциям", moved, "без пуша", was - moved, "| у остальных акций сменилось", same, "| итого", tot)
con.execute(f"COPY (SELECT num, id_contact FROM pick3 ORDER BY 1, 2) TO '{W}/dco02b.tmp' (HEADER false, FORMAT csv)")
(W / "dco02b.tmp").replace(W / "dco02b.csv")
for r in con.execute("SELECT num, count(*) FROM pick3 GROUP BY 1 ORDER BY 1").fetchall():
    print("REF", r[0], r[1])
