"""Декабрь 2026 (решения Елены 30.11.2026) → Google «CVM offline» и PUSH:
  102212–102215 — пт 18.12 «Активируй скидку на конфеты в коробках и шоколад» по сегментам (Активные и Новые / Случайные /
    Отток / Спящие). Процент Елена ещё не назвала: «Скидка» пустая, «Настройка» = нет — после её ответа проставить процент
    в название, «Скидка», купон и «Настройка» = да (--pct N).
  102228 — 28–31.12 «Активируй 100р. на чек от 1500р.» — Активные, Активные LFL и Новые, низкочастотные (1–3 визита за 6 недель,
    как 101426 ч. 1) — часть списка 102208; пуши 28 и 30.12 (Елена: «коммуникации 28 и 30»).
Запуск: .venv/Scripts/python.exe <скрипт> <папка_бэкапа> [--dry]          — записать строки
        .venv/Scripts/python.exe <скрипт> <папка_бэкапа> --pct 20 [--dry]  — проставить процент у 102212–102215
"""
import datetime as dt, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")

D = lambda d: dt.date(2026, 12, d)
SER = lambda d: (d - dt.date(1899, 12, 30)).days
WD = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]
CATALOG = "В КАТАЛОГ dixyapp://app/catalog"
GOLD_SWEET = ["62050102", "62110402", "62060203", "62060202", "62060201", "62060204"]    # 1280 конфеты в коробках, 1279 шоколад
SEGS = [("Активные, Активные LFL и Новые — тот же список, что у 102208 (офлайн и омни)", 11 / 24),
        ("Случайные — тот же список, что у 102201", 11 / 24),
        ("Отток — тот же список, что у 102202", 18 / 24),
        ("Спящие — тот же список, что у 102203", 11 / 24)]
WHAT = "конфеты в коробках и шоколад"
COUPON_DISC = ("Скидка действует на 1 покупку.\n\nДля применения скидки просто используй карту клуба друзей ДИКСИ на кассе.\n\n"
               "После активации скидка действует до 31 декабря 2026 включительно.\n\nСкидка не применяется к категориям товаров: "
               "социально значимые товары («соцтовар»), алкоголь, табак, лотерейные билеты.")


def sweet_texts(pct):
    p = f" {pct}%" if pct else ""
    return (f"Активируй{p} на {WHAT}" if pct else f"Активируй скидку на {WHAT}",
            f"Только 18.12. - скидка{p} на {WHAT}",
            "Конфеты в коробках и шоколад в плитках.\n\nАктивируй скидку. Действует только 18 декабря.\n\nСкидка не суммируется с "
            "другими акциями — применяется наиболее выгодная. Не действует на товары по жёлтым ценникам.")


def first_empty(v):
    return max(i for i, r in enumerate(v, start=1) if any(str(x).strip() for x in r)) + 1


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    bdir = Path(args[0]); bdir.mkdir(parents=True, exist_ok=True)
    dry = "--dry" in sys.argv
    ss = sc.get_spreadsheet()
    wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
    vo = wo.get_all_values(value_render_option="FORMULA")
    vp = wp.get_all_values(value_render_option="FORMULA")
    assert vo[0][27] == "Категория" and vo[0][36] == "Ограничения и комментарии" and vp[0][11] == "Номер промо"
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")

    if "--pct" in sys.argv:
        pct = int(sys.argv[sys.argv.index("--pct") + 1])
        name, ctitle, _ = sweet_texts(pct)
        upd = []
        for i, r in enumerate(vo, start=1):
            if str(r[1]).strip() in {"102212", "102213", "102214", "102215"}:
                upd += [{"range": f"A{i}", "values": [["да"]]}, {"range": f"C{i}", "values": [[name]]},
                        {"range": f"M{i}", "values": [[f"{r[1]}_{name}"]]}, {"range": f"O{i}", "values": [[name.replace('Активируй', 'Скидка')]]},
                        {"range": f"Q{i}", "values": [[f"{pct}%"]]}, {"range": f"AF{i}", "values": [[ctitle]]}]
        assert len(upd) == 24, len(upd)
        print(name, "|", ctitle)
        if not dry:
            (bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
            wo.batch_update(upd, value_input_option="USER_ENTERED"); print("записано, бэкап", stamp)
        return

    sn = {"102212", "102213", "102214", "102215", "102228"}
    assert not [r for r in vo[1:] if str(r[1]).split("_")[0].strip() in sn], "номера уже есть в CVM offline"
    assert not [r for r in vp[1:] if len(r) > 11 and str(r[11]).strip() in sn], "номера уже есть в PUSH"
    rows_o, plan = [], []
    name, ctitle, ctext = sweet_texts(None)
    for k, (seg, tm) in enumerate(SEGS):
        num = 102212 + k
        r = [""] * 37
        r[0], r[1], r[2], r[3] = "нет", num, name, seg
        r[4], r[5], r[6], r[7] = 2026, 12, D(18).isocalendar()[1], "пт"
        r[8], r[9], r[10], r[11], r[12] = SER(D(18)), SER(D(18)), "PUSH", str(num), f"{num}_{name}"
        r[14], r[25], r[27] = name.replace("Активируй", "Скидка"), "Скидка X% на категорию", "\n".join(GOLD_SWEET)
        r[29], r[31], r[32], r[33] = "да", ctitle, ctext, CATALOG
        rows_o.append(r); plan.append((D(18), num, 1, tm))
    nm = "Активируй 100р. на чек от 1500р."
    r = [""] * 37
    r[0], r[1], r[2] = "да", 102228, nm
    r[3] = "Активные, Активные LFL и Новые: низкочастотные (1–3 визита за 6 недель) — часть списка 102208 (офлайн и омни)"
    r[4], r[5], r[6], r[7] = 2026, 12, D(28).isocalendar()[1], "пн"
    r[8], r[9], r[10], r[11], r[12] = SER(D(28)), SER(D(31)), "PUSH", "102228", f"102228_{nm}"
    r[14], r[16], r[25] = nm, 100, "Скидка X р. на чек"
    r[26] = ("Акцептная скидка 100р. на покупку от 1500р. в период акции 28.12–31.12 на все товары кроме акционных. "
             "Применяется 1 раз за весь период акции")
    r[29], r[31], r[32], r[33] = "да", "До 31.12. - активируй 100р. на чек от 1500р.", COUPON_DISC, CATALOG
    rows_o.append(r); plan += [(D(28), 102228, 1, 11 / 24), (D(30), 102228, 2, 11 / 24)]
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
    print(f"CVM offline: строки {o0}–{o0 + len(rows_o) - 1}; PUSH: строки {p0}–{p0 + len(rows_p) - 1}")
    for d, num, msg, tm in plan: print(f"  {d:%d.%m} {WD[d.weekday()]} {int(tm * 24):02d}:00  {num}  msg {msg}")
    if dry: return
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
