"""Декабрь 2026 · 3-я и 4-я недели (решения Елены 30.11.2026) → Google «CVM offline» и PUSH.

Каждая акция — отдельно по сегментам, чтобы списки были разные и эффект считался отдельно (Елена: «для всех … и отток
и спящие, но акции раздели»): Активные, Активные LFL и Новые (список 102208) · Случайные (102201) · Отток (102202) · Спящие (102203).
  вс 20.12 — «Активируй 20% на икру» (скидка на категорию): 102216–102219;
  пт–вс 25–27.12 — «Активируй 20% кешбэка на игристое»: 102220–102223 (пуш — только пт: в вс пуш майонеза);
  вс 27.12 — «Активируй 20% на майонез» (скидка на категорию): 102224–102227.
  (пт 18.12 — конфеты в коробках и шоколад в плитках, 102212–102215 — ждут процента скидки, здесь их нет.)
Время пушей: Отток 18:00, остальные 11:00. Категория: у скидок — коды категорий GOLD (как 101561), у кешбэка — SKU в продаже
≥ 500 магазинов (как 101577). Кешбэк на игристое — монеты до 31.12 23:59. Тексты пушей не пишутся.
Запуск: .venv/Scripts/python.exe "output/План_декабрь_2026-11-30/dec_w34_to_sheet.py" <alc_skus.txt> <папка_бэкапа> [--dry]
"""
import datetime as dt, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")

D = lambda d: dt.date(2026, 12, d)
SER = lambda d: (d - dt.date(1899, 12, 30)).days
WD = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]
SEGS = [  # сегмент, список-источник, время пуша
    ("Активные, Активные LFL и Новые — тот же список, что у 102208 (офлайн и омни)", 11 / 24),
    ("Случайные — тот же список, что у 102201", 11 / 24),
    ("Отток — тот же список, что у 102202", 18 / 24),
    ("Спящие — тот же список, что у 102203", 11 / 24),
]
GOLD_CAVIAR = ["66040102", "66040101", "66040103", "66040105", "66040106", "66040104"]   # 1374, 1370, 1377
GOLD_MAYO = ["62013001", "62013002", "66060101", "66060102"]                             # 1042
CATALOG = "В КАТАЛОГ dixyapp://app/catalog"
DISC_TXT = ("{what}.\n\nАктивируй скидку. Действует только {day} декабря.\n\nСкидка не суммируется с другими акциями — применяется "
            "наиболее выгодная. Не действует на товары по жёлтым ценникам.")
# первый номер, название, вид, дата старта, финиш, что, коды / SKU, даты пушей
GROUPS = [
    (102216, "Активируй 20% на икру", "disc", D(20), D(20), "Икра лососевая, икра рыбная и имитированная", GOLD_CAVIAR, [D(20)]),
    (102220, "Активируй 20% кешбэка на игристое", "cb", D(25), D(27), "Игристое вино и просекко", "1176", [D(25)]),
    (102224, "Активируй 20% на майонез", "disc", D(27), D(27), "Майонез и майонезные соусы", GOLD_MAYO, [D(27)]),
]


def first_empty(v):
    return max(i for i, r in enumerate(v, start=1) if any(str(x).strip() for x in r)) + 1


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    skus = [l.rstrip("\n").split("|") for l in open(args[0], encoding="utf-8") if l.count("|") >= 3]
    spark = [s for c, s, *_ in skus if c == "1176"]
    assert len(spark) > 30
    bdir = Path(args[1]); bdir.mkdir(parents=True, exist_ok=True)
    dry = "--dry" in sys.argv
    ss = sc.get_spreadsheet()
    wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
    vo = wo.get_all_values(value_render_option="FORMULA")
    vp = wp.get_all_values(value_render_option="FORMULA")
    assert vo[0][27] == "Категория" and vo[0][36] == "Ограничения и комментарии" and vp[0][11] == "Номер промо"
    nums = [g[0] + k for g in GROUPS for k in range(4)]
    sn = {str(n) for n in nums}
    assert not [r for r in vo[1:] if str(r[1]).split("_")[0].strip() in sn], "номера уже есть в CVM offline"
    assert not [r for r in vp[1:] if len(r) > 11 and str(r[11]).strip() in sn], "номера уже есть в PUSH"

    rows_o, plan = [], []
    for n0, name, kind, a, b, what, cat, pdays in GROUPS:
        for k, (seg, tm) in enumerate(SEGS):
            num = n0 + k
            r = [""] * 37
            r[0], r[1], r[2], r[3] = "да", num, name, seg
            r[4], r[5], r[6], r[7] = 2026, 12, a.isocalendar()[1], WD[a.weekday()]
            r[8], r[9], r[10], r[11], r[12] = SER(a), SER(b), "PUSH", str(num), f"{num}_{name}"
            if kind == "disc":
                r[14], r[16], r[25] = f"Скидка 20% на {what.split(',')[0].split(' и ')[0].lower()}" if False else name.replace("Активируй", "Скидка"), "20%", "Скидка X% на категорию"
                r[27] = "\n".join(cat)
                r[31] = f"Только {a:%d.%m}. - скидка 20% на {name.split(' на ', 1)[1]}"
                r[32] = DISC_TXT.format(what=what, day=a.day)
            else:
                r[14], r[17], r[25] = "Кешбэк 20% на игристое вино и просекко", "0,2", "Кешбэк X% с покупки категории"
                r[26] = f"Акцептный кешбэк 20% монетами с суммы покупок товаров из списка SKU в период акции {a:%d.%m}–{b:%d.%m}"
                r[27], r[28] = "\n".join(spark), "31.12.2026 23:59:00"
                r[31] = f"До {b:%d.%m}. - 20% кешбэка на игристое вино и просекко"
                r[32] = (f"{what}.\n\nАктивируй и покупай с {a.day} по {b.day} декабря. Монеты придут на счёт на следующий день после "
                         "покупки — потратить можно до 31 декабря включительно.\n\n1 монета = 1 рубль.\n"
                         "Использование монет осуществляется согласно Правилам программы лояльности.")
            r[29], r[33] = "да", CATALOG
            rows_o.append(r)
            plan += [(d, num, m, tm) for m, d in enumerate(pdays, start=1)]
    plan.sort(key=lambda x: (x[0], x[1]))
    o0, p0 = first_empty(vo), first_empty(vp)
    rows_p = []
    for i0, (d, num, msg, tm) in enumerate(plan):
        i = p0 + i0
        rows_p.append([f"=VLOOKUP(L{i};'CVM offline'!B:LO;3;FALSE)", f"=VLOOKUP(L{i};'CVM offline'!B:LO;10;FALSE)",
                       f"=VLOOKUP(L{i};'CVM offline'!B:LO;2;FALSE)", f"=YEAR(H{i})", f"=MONTH(H{i})", f"=WEEKNUM(H{i};2)",
                       f"=VLOOKUP(WEEKDAY(H{i};2);'данные'!A:B;2;FALSE)", SER(d), tm,
                       f"=VLOOKUP(L{i};'CVM offline'!B:N;13;false)", "минус фрод", num, msg,
                       "", f"=LEN(N{i})", "", f"=LEN(P{i})", "купон", "", ""])
    print(f"CVM offline: строки {o0}–{o0 + len(rows_o) - 1} ({len(rows_o)}); PUSH: строки {p0}–{p0 + len(rows_p) - 1} ({len(rows_p)})")
    for d, num, msg, tm in plan:
        print(f"  {d:%d.%m} {WD[d.weekday()]} {int(tm * 24):02d}:00  {num}  msg {msg}")
    if dry:
        for r in rows_o[::4]: print([x if not isinstance(x, str) or len(x) < 100 else x[:100] + "…" for x in r])
        return
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    (bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
    (bdir / f"backup_push_{stamp}.json").write_text(json.dumps(vp, ensure_ascii=False), encoding="utf-8")
    wo.update(range_name=f"A{o0}:AK{o0 + len(rows_o) - 1}", values=rows_o, value_input_option="USER_ENTERED")
    wp.update(range_name=f"A{p0}:T{p0 + len(rows_p) - 1}", values=rows_p, value_input_option="USER_ENTERED")
    reqs = []
    for ws, first, n, ncol in ((wo, o0, len(rows_o), 37), (wp, p0, len(rows_p), 20)):
        reqs.append({"copyPaste": {
            "source": {"sheetId": ws.id, "startRowIndex": first - 2, "endRowIndex": first - 1, "startColumnIndex": 0, "endColumnIndex": ncol},
            "destination": {"sheetId": ws.id, "startRowIndex": first - 1, "endRowIndex": first - 1 + n, "startColumnIndex": 0, "endColumnIndex": ncol},
            "pasteType": "PASTE_FORMAT"}})
    ss.batch_update({"requests": reqs})
    print("бэкап", stamp)
    for r in wo.get_values(f"A{o0}:J{o0 + len(rows_o) - 1}"): print("  OFF", r)


if __name__ == "__main__":
    main()
