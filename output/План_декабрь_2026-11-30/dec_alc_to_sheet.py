"""Декабрь 2026 · алкогольные акции 1-й и 2-й недели (решения Елены 30.11.2026) → Google «CVM offline» и PUSH.

  102208 «Активируй 30% кешбэка на игристое» — Активные, Активные LFL и Новые, пт–вс 04–06.12;
  102209 «Активируй 50% кешбэка на игристое» — Отток и Спящие (тот же список, что у 102202 и 102203), 04–06.12;
  102210 «Вернём 200р. монетами с покупки крепких напитков» — Активные, Активные LFL и Новые (список 102208), пт–вс 11–13.12;
  102211 «Активируй 30% кешбэка на крепкие напитки» — Отток и Спящие (списки 102202 и 102203), 11–13.12.
Пуши — пт и вс (Елена: «2 сообщения пт и вс»): Активные и Новые 11:00, Отток и Спящие 18:00.
Категория — SKU в продаже ≥ 500 магазинов (портал cvm.live_assort, 30.11): игристое 1176; крепкое 1149, 1150, 1153, 1154, 1162.
Монеты кешбэка сгорают в следующее воскресенье (как 101576–101578): 13.12 и 20.12, 23:59.
Тексты пушей не пишутся. Перед записью — бэкап; новые строки — в конец; номера не должны встречаться в листах.
Запуск: .venv/Scripts/python.exe "output/План_декабрь_2026-11-30/dec_alc_to_sheet.py" <alc_skus.txt> <папка_бэкапа> [--dry]
   alc_skus.txt — «cat|sku|name|shops» (выгрузка cvm.live_assort).
"""
import datetime as dt, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")

D = lambda d: dt.date(2026, 12, d)
SER = lambda d: (d - dt.date(1899, 12, 30)).days
WD = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]
MON = {12: "декабря"}
SEG_AN = "Активные, Активные LFL и Новые (офлайн и омни)"
SEG_OS = "Отток, Спящие — тот же список, что у 102202 и 102203 (офлайн и омни)"
SPARK, STRONG = {"1176"}, {"1149", "1150", "1153", "1154", "1162"}
# номер, название, сегмент, старт, финиш, сгорание, вид, %, или ₽, время пушей, что (для купона)
P = [
    (102208, "Активируй 30% кешбэка на игристое", SEG_AN, D(4), D(6), D(13), "pct", 30, 11 / 24, "Игристое вино и просекко", SPARK),
    (102209, "Активируй 50% кешбэка на игристое", SEG_OS, D(4), D(6), D(13), "pct", 50, 18 / 24, "Игристое вино и просекко", SPARK),
    (102210, "Вернём 200р. монетами с покупки крепких напитков", SEG_AN, D(11), D(13), D(20), "rub", 200, 11 / 24, "Крепкие напитки: водка, настойки, коньяк, виски, бренди", STRONG),
    (102211, "Активируй 30% кешбэка на крепкие напитки", SEG_OS, D(11), D(13), D(20), "pct", 30, 18 / 24, "Крепкие напитки: водка, настойки, коньяк, виски, бренди", STRONG),
]
ALL = [p[0] for p in P]


def first_empty(v):
    return max(i for i, r in enumerate(v, start=1) if any(str(x).strip() for x in r)) + 1


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    skus = [l.rstrip("\n").split("|") for l in open(args[0], encoding="utf-8") if l.count("|") >= 3]
    bdir = Path(args[1]); bdir.mkdir(parents=True, exist_ok=True)
    dry = "--dry" in sys.argv
    codes = {k: [s for c, s, *_ in skus if c in cats] for k, cats in (("spark", SPARK), ("strong", STRONG))}
    assert len(codes["spark"]) > 30 and len(codes["strong"]) > 150, {k: len(v) for k, v in codes.items()}

    ss = sc.get_spreadsheet()
    wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
    vo = wo.get_all_values(value_render_option="FORMULA")
    vp = wp.get_all_values(value_render_option="FORMULA")
    assert vo[0][27] == "Категория" and vo[0][13] == "Примерное количество клиентов" and vo[0][36] == "Ограничения и комментарии"
    assert vp[0][11] == "Номер промо" and vp[0][17] == "Экран - ссылка"
    sn = {str(n) for n in ALL}
    assert not [r for r in vo[1:] if str(r[1]).split("_")[0].strip() in sn], "номера уже есть в CVM offline"
    assert not [r for r in vp[1:] if len(r) > 11 and str(r[11]).strip() in sn], "номера уже есть в PUSH"

    rows_o, plan_p = [], []
    for num, name, seg, a, b, burn, kind, val, tm, what, cats in P:
        cl = "\n".join(codes["spark" if cats is SPARK else "strong"])
        r = [""] * 37
        r[0], r[1], r[2], r[3] = "да", num, name, seg
        r[4], r[5], r[6], r[7] = 2026, 12, a.isocalendar()[1], WD[a.weekday()]
        r[8], r[9], r[10], r[11], r[12] = SER(a), SER(b), "PUSH", str(num), f"{num}_{name}"
        per = f"{a.day} по {b.day} {MON[12]}"
        if kind == "pct":
            r[14], r[17], r[25] = f"Кешбэк {val}% на {what.split(':')[0].lower()}", f"0,{val // 10}", "Кешбэк X% с покупки категории"
            r[26] = f"Акцептный кешбэк {val}% монетами с суммы покупок товаров из списка SKU в период акции {a:%d.%m}–{b:%d.%m}"
            r[31] = f"До {b:%d.%m}. - {val}% кешбэка на {what.split(':')[0].lower()}"
            r[32] = (f"{what}.\n\nАктивируй и покупай с {per}. Монеты придут на счёт на следующий день после покупки — "
                     f"потратить можно до {burn.day} {MON[12]} включительно.\n\n1 монета = 1 рубль.\n"
                     "Использование монет осуществляется согласно Правилам программы лояльности.")
        else:
            r[14], r[17], r[25] = name, val, "Кешбэк X р. с покупки категории"
            r[26] = f"{val} р. монетами с суммы покупок товаров из списка SKU в период акции. Ограничение: 1 раз за период акции"
            r[31] = f"До {b:%d.%m}. - {val} монет с покупки крепких напитков"
            r[32] = (f"{what}.\n\nПокупай с картой клуба Друзей Дикси на кассе или при онлайн-заказе в приложении ДИКСИ с {per}. "
                     f"Монеты придут на счёт на следующий день после покупки — потратить можно до {burn.day} {MON[12]} 2026 включительно.\n\n"
                     "1 монета = 1 рубль.\n\nПовышенный кешбэк начисляется на товары без скидок и товары, не участвующие в других акциях. "
                     f"Бонус в размере {val} монет можно получить один раз за весь период проведения акции.\n\n"
                     "Использование монет осуществляется согласно Правилам программы лояльности. Монеты по акции можно использовать "
                     "для онлайн-заказа из каталога в приложении.")
        r[27], r[28], r[29], r[33] = cl, f"{burn:%d.%m.%Y} 23:59:00", "да", "подборка"
        rows_o.append(r)
        plan_p += [(d, num, k, tm) for k, d in enumerate((a, b), start=1)]
    plan_p.sort(key=lambda x: (x[0], ALL.index(x[1])))

    o0, p0 = first_empty(vo), first_empty(vp)
    rows_p = []
    for k, (d, num, msg, tm) in enumerate(plan_p):
        i = p0 + k
        rows_p.append([f"=VLOOKUP(L{i};'CVM offline'!B:LO;3;FALSE)", f"=VLOOKUP(L{i};'CVM offline'!B:LO;10;FALSE)",
                       f"=VLOOKUP(L{i};'CVM offline'!B:LO;2;FALSE)", f"=YEAR(H{i})", f"=MONTH(H{i})", f"=WEEKNUM(H{i};2)",
                       f"=VLOOKUP(WEEKDAY(H{i};2);'данные'!A:B;2;FALSE)", SER(d), tm,
                       f"=VLOOKUP(L{i};'CVM offline'!B:N;13;false)", "минус фрод", num, msg,
                       "", f"=LEN(N{i})", "", f"=LEN(P{i})", "подборка", "", ""])
    print(f"CVM offline: строки {o0}–{o0 + len(rows_o) - 1}; PUSH: строки {p0}–{p0 + len(rows_p) - 1}")
    for d, num, msg, tm in plan_p:
        print(f"  {d:%d.%m} {WD[d.weekday()]} {int(tm * 24):02d}:00  {num}  msg {msg}")
    print("SKU: игристое", len(codes["spark"]), "крепкое", len(codes["strong"]))
    if dry:
        for r in rows_o: print([x if not isinstance(x, str) or len(x) < 120 else x[:120] + "…" for x in r])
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
    print("  PUSH", wp.get_values(f"A{p0}:M{p0}")[0][:13])


if __name__ == "__main__":
    main()
