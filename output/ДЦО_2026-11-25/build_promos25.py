# ДЦО 25.11: 48 акций из подбора final25.json → promos25.json (номер, имя, имя ML, заголовок, тело, GOLD, сегмент) и slots25.tsv.
# Как build_promos.py 18.11; номера с 101644 (в Google последний 101643, 25.11 11:10); заголовок «25.11. 🫰-X% на …» (шаблон 18.11),
# тело — общее ДЦО 11.11/18.11; сегмент и пометка ячеек — из cells25.json (seg_text, note), если он уже есть.
import json, sys, io, re, os, collections
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")
D = os.path.dirname(os.path.abspath(__file__)) + "/"
F = json.load(open(D + "final25.json", encoding="utf-8"))
CFG = json.load(open(D + "cells25.json", encoding="utf-8")) if os.path.exists(D + "cells25.json") else {}
FIRST = 101644
BODY = "и ещё 1000 продуктов со скидками до 70%. Закупись нужными продуктами в ДИКСИ."
N = [
 ("Плов Take it", "плов Take it"), ("Lipton газированный", "второй Lipton"), ("Вода Галерея источников", "вторую воду Галерея"),
 ("Виноград Тайфи", "виноград Тайфи"), ("Молоко Домик в деревне", "молоко Домик в деревне"), ("Лапша Роллтон", "лапшу Роллтон"),
 ("Хлеб Даниловский", "хлеб Даниловский"), ("Хлебушки заварные", "заварные хлебушки"), ("Творог Домик в деревне", "второй творог Домик"),
 ("Творог Простоквашино", "творог Простоквашино"), ("Кукуруза Bonduelle", "кукурузу Bonduelle"), ("Брокколи Агама", "вторую брокколи Агама"),
 ("Баклажаны", "баклажаны"), ("Паштет Рублевский", "второй паштет Рублевский"), ("Фасоль Круглое лето", "фасоль Круглое лето"),
 ("Шампиньоны", "шампиньоны"), ("Туалетная бумага Papia", "туалетную бумагу Papia"), ("Grass для ванной", "Grass для ванной"),
 ("Щётка Biomed", "щётку Biomed"), ("Щётка Biomed", "щётку Biomed"), ("Салфетки Солнце и Луна", "салфетки Солнце и Луна"),
 ("Яблоки красные", "красные яблоки"), ("Картофель белорусский", "картофель"), ("Морковь", "вторую морковь"),
 ("Апельсины", "апельсины"), ("Сыр чечил", "второй чечил"), ("Сыр Российский Хуторок", "сыр Российский"),
 ("Томаты черри", "томаты черри"), ("Сыр Адыгейский Хуторок", "адыгейский сыр"), ("Авокадо Хаас", "авокадо"),
 ("Морковь по-корейски", "морковь по-корейски"), ("Жидкая карамель", "вторую жидкую карамель"), ("Геркулес Монастырский", "Геркулес"),
 ("Геркулес Монастырский", "Геркулес"), ("Чернослив в глазури", "чернослив в глазури"), ("Майонез Мистер Рикко", "второй Мистер Рикко"),
 ("Nescafe Gold", "Nescafe Gold"), ("Вода Горная вершина", "вторую Горную вершину"), ("Сырок глазированный", "второй сырок"),
 ("Йогурт O!Life", "второй йогурт O!Life"), ("Томаты Дядя Ваня", "томаты Дядя Ваня"), ("Картофель фри", "вторую картошку фри"),
 ("Тесто слоёное", "второе тесто"), ("Гречка Националь", "гречку Националь"), ("Крекер TUC", "крекер TUC"),
 ("Паштет Hame", "второй паштет Hame"), ("Крем-мыло Aura", "крем-мыло Aura"), ("Масло Вкуснотеево", "масло Вкуснотеево"),
]
ML_OVR = {101646: "Вода Галерея", 101652: "Творог Домик", 101679: "Майонез Рикко"}
pk = lambda v: (v["sku"], v["mech"], v["disc"])
groups = collections.OrderedDict()
for v in F:
    groups.setdefault(pk(v), []).append(v)
assert len(groups) == len(N), (len(groups), len(N))
P, key2num = [], {}
for i, (k, vs) in enumerate(groups.items()):
    num = FIRST + i; v = vs[0]; short, tail = N[i]
    ds = sorted({x["d"] for x in vs}); only = ds[0] if len(ds) == 1 else ""
    sec = v["typ"] == "C"
    x = int(re.search(r"(\d+)\s*$", v["mech"]).group(1)) if sec else v["disc"]
    kind = "ДЦО на второй" if sec else ("ДЦО скидка" if v["mech"] == "СКИДКА" else "ДЦО по карте")
    name = f"ДЦО {short}{' ' + only if only else ''} -{x}%{' на второй' if sec else ''}"
    ml_core = re.sub(r"[^0-9A-Za-zА-Яа-яЁё ]", " ", f"{ML_OVR.get(num, short)}{' ' + only if only else ''}{' второй' if sec else ''} {x}")
    ml = re.sub(r"\s+", " ", f"{num}_ДЦО {ml_core}").strip()
    title = f"25.11. 🫰-{x}% на {tail}"
    P.append(dict(num=num, name=name, ml=ml, title=title, body=BODY, gold=v["sku"], kind=kind, x=x, cat=v["k"], catname=v["catname"],
                  product=v["name"], until=v["e"], districts=ds, clusters=sorted({x["cl"] for x in vs}), nf=v["nf"],
                  seg=CFG.get("seg_text", "Активные, Новые"), cellnote=CFG.get("note", "")))
    key2num[k] = num
print("ML > 40:", [(p["ml"], len(p["ml"])) for p in P if len(p["ml"]) > 40])
print("title > 40:", [(p["title"], len(p["title"])) for p in P if len(p["title"]) > 40])
S = []
for c in range(1, 11):
    seen = collections.OrderedDict()
    for v in F:
        if v["cl"] == c:
            seen.setdefault((v["nf"], v["k"], v["rank"]), {})[v["d"]] = key2num[pk(v)]
    for j, ((nf, k, rank), dd) in enumerate(seen.items()):
        S.append((c, j, k, dd.get("ЦФО", 0), dd.get("СЗФО", 0), int(nf), int((not nf) and rank == 1)))
assert all(sum(1 for s in S if s[0] == c and s[6]) == 1 for c in range(1, 11))
with open(D + "slots25.tsv", "w", encoding="utf-8", newline="\n") as f:
    f.write("# cl\tslot\tcat\tpromo_cfo\tpromo_szfo\tnf\tdefault\n")
    for s in S: f.write("\t".join(map(str, s)) + "\n")
json.dump(P, open(D + "promos25.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("slots", len(S), "max per cluster", max(collections.Counter(s[0] for s in S).values()))
for p in P: print(p["num"], p["name"], "|", p["ml"], len(p["ml"]), "|", p["title"], len(p["title"]))
