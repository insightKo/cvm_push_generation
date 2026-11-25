# ДЦО 25.11: размер групп ритма в аудитории 25.11 (только агрегаты; aud.duckdb на ru)
import duckdb
con = duckdb.connect("/tmp/dco2511/aud.duckdb", read_only=True)
q = """SELECT CASE WHEN days_pre = 0 THEN 'нет покупок 28д' WHEN rec_pre > 28.0 / days_pre * 1.5 THEN 'пора'
                  WHEN rec_pre >= 28.0 / days_pre THEN 'в срок' ELSE 'только был' END AS due,
              cl = 5 AS cl5, count(*)
       FROM e WHERE seg BETWEEN 1 AND 3 AND cl BETWEEN 1 AND 10 AND NOT busy GROUP BY ALL ORDER BY 1, 2"""
for r in con.execute(q).fetchall(): print(*r)
