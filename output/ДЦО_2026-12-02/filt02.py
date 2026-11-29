"""ДЦО 02.12 «свой товар»: фильтр кандидатов cand02.tsv → cand02f.tsv (строка = товар × округ × условие).
Не берём (как 18.11/25.11): алкоголь, табак, служебное (группы 3, 7, 20), энергетики (1316); товары без категории CVM (нет в живом
ассортименте — не проверить на алкоголь и наличие); продаются меньше чем в 500 магазинах; акция кончается раньше 05.12 (пуш 02.12,
окно эффекта 4 дня); «по карте/скидка» меньше 8 % и соусы/мелочь у еды; при двух условиях товара в округе — «по карте/скидка»
раньше «на второй», затем глубже скидка."""
import csv, sys, collections
sys.stdout.reconfigure(encoding="utf-8")
GROUPS_OFF, ENERGY = {3, 7, 20}, {1316}
SAUCE = {1073, 1042, 1051, 1052, 1057, 1063, 1068, 1081, 1092, 1104, 1662}
CHEAP_SMALL = {1289, 1295, 1299, 1300}
INSTANT_COFFEE = {1387, 1391}   # растворимый кофе и 3в1 не промотируем (dixy-rules kz; 30.11 из набора 02.12 снята 101726 Нескафе Раф)
NONFOOD_GRP = {13, 14, 17, 18, 19}
BABY_NONFOOD = {1511, 1513, 1514, 1516, 1517, 1522, 1523, 1524, 1525, 1526, 1527, 1528, 1529, 1530, 1531, 1533, 1535, 1536, 1537,
                1544, 1545, 1546, 1550, 1552}
rows = list(csv.DictReader(open("cand02.tsv", encoding="utf-8"), delimiter="\t"))
why = collections.Counter(); keep = {}
for r in rows:
    if not r["cat"]:
        why["без категории"] += 1; continue
    k, g = int(r["cat"]), int(r["grp"])
    if k in INSTANT_COFFEE:
        why["растворимый кофе"] += 1; continue
    if g in GROUPS_OFF or k in ENERGY:
        why["алкоголь/табак/энергетики/служебное"] += 1; continue
    if int(r["shops"] or 0) < 500:
        why["меньше 500 магазинов"] += 1; continue
    if r["e"] < "2026-12-05":
        why["кончается до 05.12"] += 1; continue
    typ = "C" if r["mech"].startswith("СКИДКА НА ВТОРОЙ") else "T"
    nf = g in NONFOOD_GRP or k in BABY_NONFOOD
    disc = int(float(r["disc"])) if r["disc"] else None
    if typ == "T" and (disc is None or disc < 8 or (not nf and k in SAUCE | CHEAP_SMALL)):
        why["скидка < 8% или соус/мелочь"] += 1; continue
    x = dict(sku=r["sku"], d=r["district"], typ=typ, mech=r["mech"], n1=r["n1"], disc=disc, s=r["s"], e=r["e"], name=r["name"],
             cat=k, catname=r["catname"], grp=g, nf=int(nf), shops=int(r["shops"]), checks=int(r["checks"] or 0),
             p1=r["price_regular"], p2=r["price_promo"], form=r["form"], total=r["total_no"])
    key = (r["sku"], r["district"]); cur = keep.get(key)
    rank = lambda v: (v["typ"] != "T", -(v["disc"] or 0))
    if cur is None or rank(x) < rank(cur):
        keep[key] = x
out = sorted(keep.values(), key=lambda v: (v["grp"], v["cat"], -v["checks"], v["sku"], v["d"]))
with open("cand02f.tsv", "w", encoding="utf-8", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=list(out[0]), delimiter="\t"); w.writeheader(); w.writerows(out)
print("строк", len(rows), "→ товар×округ", len(out), "товаров", len({v["sku"] for v in out}))
print("отсеяно:", dict(why))
print("тип:", collections.Counter(v["typ"] for v in out), "нон-фуд:", sum(v["nf"] for v in out))
nocat = [r["name"] for r in rows if not r["cat"]]
print("без категории, примеры:", nocat[:15])
