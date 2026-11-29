# ДЦО 02.12, добавка 35 акций: output/CVM_DCO_20261202b.sql из скрипта 18.11 (ревью sql-senior, выполнен 18.11) — как gen_sql02.py
# (тот же набор замен, КГ 10 %), отличаются только: номера 101709–101743, транспортная таблица lists.dco_20261202b,
# метка в сообщениях «DCO 02.12 add», шапка-описание head02b.txt. Вход: promos02b.json, refs02b.tsv (id_promo<TAB>n), head02b.txt.
import json, re, sys, io
from pathlib import Path
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")
H = Path(__file__).resolve().parent
ROOT = H.parents[1]
src = (ROOT / "output/CVM_DCO_20261118.sql").read_text(encoding="utf-8")
P = json.load(open(H / "promos02b.json", encoding="utf-8"))
ref = {int(a): int(b) for a, b in (l.split("\t") for l in open(H / "refs02b.tsv", encoding="utf-8") if l.strip())}
nums = [p["num"] for p in P]
assert sorted(ref) == nums and nums == sorted(set(nums)), "номера как в раздаче"
assert 101726 not in nums, "101726 снята 30.11: растворимый кофе не промотируем"   # номера подряд, кроме снятой 101726
assert nums[0] == 101709 and nums[-1] == 101743
assert min(ref.values()) > 0, "акция без клиентов"   # ревью sql-senior 30.11, страховка Б
lo, hi, n = nums[0], nums[-1], len(nums)
total = sum(ref.values())
sp = lambda x: f"{x:,}".replace(",", " ")
head = (H / "head02b.txt").read_text(encoding="utf-8").format(n=n, lo=lo, hi=hi, total=sp(total)).rstrip("\n") + "\n"
body = src[src.index("SET QUOTED_IDENTIFIER ON"):]
rep = [("'2026-11-18'", "'2026-12-02'"), ("DCO 18.11", "DCO 02.12 add"),
       ("101579-101643", f"{lo}-{hi}"), ("101579–101643", f"{lo}–{hi}"), ("between 101579 and 101643", f"between {lo} and {hi}"),
       (") < 65\n", f") < {n}\n"), (") = 65\n", f") = {n}\n"), ("N' of ', 65 -", f"N' of ', {n} -"),
       ("all 65 lists", f"all {n} lists"), ("by 65 lists", f"by {n} lists"), ("все 65 шапок", f"все {n} шапок"),
       ("сводка по всем 65 акциям", f"сводка по всем {n} акциям"),
       ("lists.dco_20261118", "lists.dco_20261202b"),
       ("(2 928 387 строк, клиент один раз)", f"({sp(total)} строк, клиент один раз)"),
       ("-- раздача на 18.11 (ru: cvm-api:/tmp/dco1811/assign18.log)", "-- раздача добавки на 02.12 (ru: cvm-api:/tmp/dco0212b, dco02b_pull)"),
       ("-- КГ 5% по каждой акции: страты RN/20", "-- КГ 10% по каждой акции: страты RN/10"),
       ("\t\t, SEGMENT = RN/20\n", "\t\t, SEGMENT = RN/10\n")]
for a, b in rep:
    assert a in body, ("нет в исходнике", a)
    body = body.replace(a, b)
vals = []
for i, p in enumerate(P):
    sep = " " if i == 0 else ","
    vals.append(f"\t{sep} ({p['num']}, N'{p['name'].replace(chr(39), chr(39) * 2)}', N'{p['ml'].replace(chr(39), chr(39) * 2)}')")
body, k = re.subn(r"from \(values\n.*?\n\t\) v \(ID_PROMO, PROMO_NAME, PROMO_NAME_ML\)",
                  lambda m: "from (values\n" + "\n".join(vals) + "\n\t) v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML)", body, flags=re.S)
assert k == 1
items = [f"({a}, {b:>7})" for a, b in sorted(ref.items())]
lines = [("\t  " if i == 0 else "\t, ") + ", ".join(items[i:i + 7]) for i in range(0, len(items), 7)]
body, k = re.subn(r"insert into #ref \(ID_PROMO, N_REF\) values\n.*?\n\n",
                  lambda m: "insert into #ref (ID_PROMO, N_REF) values\n" + "\n".join(lines) + "\n\n", body, flags=re.S)
assert k == 1
old = {str(x) for x in range(101579, 101644)} | {str(x) for x in range(101644, 101709)}
left = [x for x in re.findall(r"\b10\d{4}\b", body) if x in old] + re.findall(r"18\.11|20261118|2026-11-18|dco1811|RN/20|КГ 5%|dco_20261202\b", body)
assert not left, left[:10]
out = head + "\n" + body
(ROOT / "output/CVM_DCO_20261202b.sql").write_text(out, encoding="utf-8", newline="\n")
print("ok", n, "акций", lo, hi, total, "строк раздачи; файл", len(out), "знаков")
