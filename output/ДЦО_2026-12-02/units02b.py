# ДЦО 02.12, добавка 35 акций (Елена 30.11 «3 б»): номер акции u из curve.txt (жадный подбор 29.11 на ru) → товар и условие.
# Повторяет units из assign02.py: GROUP BY sku, typ, mech, disc, нумерация ORDER BY sku, typ, mech, disc (NULL в конце).
# Сверка: u первых 65 мест должны дать те же товары, что assign65.out. Выход: units02b.tsv (k 66–100).
import csv, sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")
rows = list(csv.DictReader(open("cand02f.tsv", encoding="utf-8"), delimiter="\t"))
g = {}
for r in rows:
    key = (r["sku"], r["typ"], r["mech"], int(r["disc"]) if r["disc"] else None)
    g.setdefault(key, []).append(r)
keys = sorted(g, key=lambda k: (k[0].encode(), k[1].encode(), k[2].encode(), (k[3] is None, k[3] or 0)))
U = {i + 1: k for i, k in enumerate(keys)}
print("акций-кандидатов", len(U))
cur = [l.rstrip("\n").split("\t") for l in open("curve.txt", encoding="utf-8")]
a65 = [x for x in (l.rstrip("\n").split("\t") for l in open("assign65.out", encoding="utf-8")) if len(x) == 14 and x[0].isdigit()]
bad = [(x[0], x[1], x[2], U[int(x[1])]) for x in a65 if U[int(x[1])][0] != x[2] or U[int(x[1])][1] != x[3] or str(U[int(x[1])][3]) != x[5]]
assert len(a65) == 65 and not bad, bad[:5]
assert [int(c[1]) for c in cur[:65]] == [int(x[1]) for x in a65], "порядок первых 65 не совпал"
with open("units02b.tsv", "w", encoding="utf-8", newline="\n") as f:
    f.write("k\tu\tsku\ttyp\tmech\tdisc\te\tds\tcat\tnf\tgreedy_n\tname\tn1\n")
    for c in cur[65:100]:
        k, u, n = int(c[0]), int(c[1]), int(c[2])
        sku, typ, mech, disc = U[u]; rr = g[U[u]]
        e = min(r["e"] for r in rr); ds = ",".join(sorted({r["d"] for r in rr}))
        f.write("\t".join(map(str, [k, u, sku, typ, mech, "" if disc is None else disc, e, ds, rr[0]["cat"], rr[0]["nf"], n, rr[0]["name"], rr[0]["n1"]])) + "\n")
        print(k, u, sku, typ, mech, disc, e, ds, n, "|", rr[0]["name"], "|", rr[0]["n1"], "|", rr[0]["catname"])
print("первые 65 совпали; добавка", sum(int(c[2]) for c in cur[65:100]))
