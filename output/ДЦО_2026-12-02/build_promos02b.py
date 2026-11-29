# ДЦО 02.12, добавка 35 акций (Елена 30.11 «3 б»): места 66–100 жадного подбора (units02b.tsv) → promos02b.json и map02b.tsv (u → номер).
# Номера 101709–101743 (первые 65 — 101644–101708); заголовок и тело — как у первых 65 (build_promos02.py).
# Имена акций и ML не должны совпадать с первыми 65 (promos02.json).
import json, sys, io, re, os, csv
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")
D = os.path.dirname(os.path.abspath(__file__)) + "/"
FIRST = 101709
N = {
 66: ("Свёкла варёная", "варёную свёклу"), 67: ("Шоколад Alpen Gold", "второй Alpen Gold"),
 68: ("Биойогурт Актибио вишня", "йогурт Актибио"), 69: ("Сыр Российский Брест-Литовск 130 г", "сыр Брест-Литовск"),
 70: ("Конфеты Отломи Акконд", "конфеты Отломи"), 71: ("Сыр Финский Брест-Литовск", "сыр Финский"),
 72: ("Лапша Роллтон яичная", "лапшу Роллтон"), 73: ("Ветчина Империя вкуса с индейкой", "ветчину с индейкой"),
 74: ("Крабовое мясо Vici", "второе крабовое мясо"), 75: ("Пирожное Медвежонок Барни", "пирожное Барни"),
 76: ("Сырок А.Ростагрокомплекс ванильный", "второй сырок"), 77: ("Ватрушка с творогом Коломенское", "вторую ватрушку"),
 78: ("Сыр Гауда Брест-Литовск", "сыр Гауда"), 79: ("Вода Новотерская", "воду Новотерская"),
 80: ("Напиток Сенежская лимон-мята", "воду Сенежская"), 81: ("Сельдь Vici к картошке", "вторую сельдь Vici"),
 82: ("Печенье Коржик Дымка", "Коржик с орехом"), 83: ("Кофе Нескафе Раф", "Нескафе Раф"),
 84: ("Грецкий орех", "грецкие орехи"), 85: ("Филе минтая Бореалис", "филе минтая"),
 86: ("Плов Take it с курицей", "плов Take it"), 87: ("Пельмени Сибирская коллекция", "вторые пельмени"),
 88: ("Морковь мытая", "вторую морковь"), 89: ("Сыр Тильзитер Брест-Литовск", "сыр Тильзитер"),
 90: ("Сок Сады Придонья яблочный", "сок Сады Придонья"), 91: ("Сыр творожный Экомилк", "второй сыр Экомилк"),
 92: ("Печенье Яшкино Американское", "печенье Яшкино"), 93: ("Сосиски Классические Велком", "сосиски Велком"),
 94: ("Колбаса Папа может Молочная", "колбасу Папа может"), 95: ("Коса копчёная Хуторок", "косичку Хуторок"),
 96: ("Сливки порционные Эрманн", "вторые сливки Эрманн"), 97: ("Сыр Вкуснотеево сливочный", "сыр Вкуснотеево"),
 98: ("Пудинг Эрманн шоколадный", "второй пудинг Эрманн"), 99: ("Kinder Сюрприз сюжетный", "второй Kinder Сюрприз"),
 100: ("Рулет Русский бисквит", "второй рулет"),
}
ML_OVR = {69: "Сыр Брест Литовск 130", 71: "Сыр Финский", 73: "Ветчина Империя вкуса", 
          78: "Сыр Гауда", 80: "Сенежская лимон мята",
          89: "Сыр Тильзитер", 95: "Коса Хуторок", 99: "Kinder сюжет",
          76: "Сырок ваниль", 77: "Ватрушка", 81: "Сельдь Vici", 87: "Пельмени Сибирские", 91: "Творожный Экомилк",
          92: "Печенье Американское", 93: "Сосиски Велком", 94: "Колбаса Папа может", 96: "Сливки Эрманн",
          98: "Пудинг Эрманн", 100: "Рулет Русский"}
TAIL = "И ещё 1000 продуктов со скидками до 70%. Забирай в ДИКСИ по пути домой."
cand = {}
for r in csv.DictReader(open(D + "cand02f.tsv", encoding="utf-8"), delimiter="\t"):
    cand.setdefault(r["sku"], []).append(r)
U = list(csv.DictReader(open(D + "units02b.tsv", encoding="utf-8"), delimiter="\t"))
assert [int(x["k"]) for x in U] == list(range(66, 101)) and set(N) == set(range(66, 101))
P = []
for x in U:
    k, u, sku, typ, disc, e, ds = int(x["k"]), int(x["u"]), x["sku"], x["typ"], x["disc"], x["e"], x["ds"]
    rr = [r for r in cand[sku] if r["typ"] == typ and str(r["disc"]) == disc and r["mech"] == x["mech"]]
    r = rr[0]
    dists = sorted({q["d"] for q in rr}); assert ",".join(dists) == ds, (k, dists, ds)
    only = dists[0] if len(dists) == 1 else ""
    sec = typ == "C"
    pct = int(re.match(r"\d+", r["n1"]).group()) if sec else int(disc)
    short, tail = N[k]
    num = FIRST + k - 66
    until = f"{e[8:10]}.{e[5:7]}"
    name = f"ДЦО {short}{' ' + only if only else ''} -{pct}%{' на второй' if sec else ''}"
    ml = re.sub(r"\s+", " ", re.sub(r"[^0-9A-Za-zА-Яа-яЁё_ ]", " ", f"{num}_ДЦО {ML_OVR.get(k, short)}{' ' + only if only else ''}{' второй' if sec else ''} {pct}")).strip()
    title = f"🫰-{pct}% на {tail}"
    cond = f"По карте до {until}." if r["mech"] == "ПО КАРТЕ" else f"До {until}."
    kind = "ДЦО на второй" if sec else ("ДЦО по карте" if r["mech"] == "ПО КАРТЕ" else "ДЦО скидка")
    P.append(dict(k=k, u=u, num=num, name=name, ml=ml, title=title, body=f"{cond} {TAIL}", gold=sku, kind=kind, pct=pct, product=r["name"],
                  catname=r["catname"], until=until, districts=dists, mech=r["mech"], n1=r["n1"], p1=r["p1"], p2=r["p2"],
                  seg="Активные, Новые; свой товар ДЦО (покупали товар за 6 недель)"))
old = json.load(open(D + "promos02.json", encoding="utf-8"))
print("ML > 40:", [(p["num"], p["ml"], len(p["ml"])) for p in P if len(p["ml"]) > 40])
print("заголовок > 30:", [(p["num"], p["title"], len(p["title"])) for p in P if len(p["title"]) > 30])
print("заголовок > 22:", sum(1 for p in P if len(p["title"]) > 22), "из", len(P))
print("заголовок как у первых 65:", [(p["num"], p["title"]) for p in P if p["title"] in {o["title"] for o in old}])
allp = old + P
assert len({p["ml"] for p in allp}) == len(allp) and len({p["name"] for p in allp}) == len(allp), "имена не уникальны"
assert not [p for p in P if len(p["ml"]) > 40 or len(p["title"]) > 30]
json.dump(P, open(D + "promos02b.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
with open(D + "map02b.tsv", "w", encoding="utf-8", newline="\n") as f:
    for p in P: f.write(f"{p['u']}\t{p['num']}\n")
for p in P: print(p["num"], "|", p["name"], "|", p["ml"], len(p["ml"]), "|", p["title"], len(p["title"]), "|", p["body"][:19])
