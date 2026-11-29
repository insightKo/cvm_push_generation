"""Декабрь 2026 · подготовка к Новому году (решения Елены 30.11.2026) → Google «CVM offline» и PUSH.

  102201 «Дарим 100р. монетами к Новому году» — Случайные; 102202 — 150р., Отток; 102203 — 200р., Спящие.
    Начисление каждый вторник без активации, монеты до воскресенья 23:59: 01–06, 08–13, 15–20, 22–27.12 (_1…_4).
    Пуши: вторник при начислении и пятница — повтор (Елена: «вт при начислении и пт повтор»).
  102204 / 102205 / 102206 «Активируй 300р. на чек от 1500р.» — Случайные / Отток / Спящие, 28–31.12, пуши 28 и 30.12.
    Список — тот же, что у серии своего сегмента (Елена: «сегмент … один и тот же до конца месяца»).
  102207 «Баланс баллов» — вся база, пуш 31.12 утром.
Время: Случайные и Спящие 11:00, Отток 18:00 (вечерние пуши Оттоку, решение 17.11), баланс 31.12 — 10:00.
Заголовки и тексты пушей не пишутся (согласуются отдельно). «Ограничения и комментарии» — пусто (колонка выходит на портал).
Количество клиентов: --counts файл «номер<TAB>клиентов на отправку» — пишет только число в уже записанные строки.
Перед записью — бэкап обоих листов; новые строки — только в пустые в конце, номера не должны встречаться в листах.
Запуск: .venv/Scripts/python.exe "output/План_декабрь_2026-11-30/dec_series_to_sheet.py" <папка_бэкапа> [--dry] [--counts файл]
"""
import datetime as dt, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")

D = lambda d, m=12: dt.date(2026, m, d)
SER = lambda d: (d - dt.date(1899, 12, 30)).days
WD = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]
CATALOG = "В КАТАЛОГ dixyapp://app/catalog"
WAVES = [(D(1), D(6)), (D(8), D(13)), (D(15), D(20)), (D(22), D(27))]
SERIES = [  # номер, сегмент, монет, время
    (102201, "Случайные", 100, 11 / 24),
    (102202, "Отток", 150, 18 / 24),
    (102203, "Спящие", 200, 11 / 24),
]
DISC = [(102204, "Случайные", 11 / 24), (102205, "Отток", 18 / 24), (102206, "Спящие", 11 / 24)]
BAL = 102207
ALL = [n for n, *_ in SERIES] + [n for n, *_ in DISC] + [BAL]

COUPON_SER = ("для любых покупок\nс картой клуба друзей ДИКСИ в магазине\nили онлайн-заказа в приложении ДИКСИ с доставкой "
              "(от 40 мин) или самовывозом\nс {a} по {b} включительно.\n\nМонеты уже на счёте.\n\n1 монета = 1 рубль.\n"
              "Использование монет осуществляется согласно Правилам программы лояльности.")
COUPON_DISC = ("Скидка действует на 1 покупку.\n\nДля применения скидки просто используй карту клуба друзей ДИКСИ на кассе.\n\n"
               "После активации скидка действует до 31 декабря 2026 включительно.\n\nСкидка не применяется к категориям товаров: "
               "социально значимые товары («соцтовар»), алкоголь, табак, лотерейные билеты.")


def first_empty(v):
    return max(i for i, r in enumerate(v, start=1) if any(str(x).strip() for x in r)) + 1


def offline_rows():
    rows = []
    for num, seg, coins, _ in SERIES:
        name = f"Дарим {coins}р. монетами к Новому году"
        for k, (a, b) in enumerate(WAVES, start=1):
            r = [""] * 37
            r[0], r[1], r[2], r[3] = "да", f"{num}_{k}", name, seg
            r[4], r[5], r[6], r[7] = 2026, 12, a.isocalendar()[1], WD[a.weekday()]
            r[8], r[9], r[10], r[11], r[12] = SER(a), SER(b), "PUSH", str(num), f"{num}_{name}"
            r[14] = f"Дарим {coins}р. монетами каждую неделю к Новому году на любые покупки в ДИКСИ"
            r[17], r[25] = coins, "Начисление монет"
            r[26] = (f"Начисление {coins} монет на счёт клиентам сегмента во вторник {a:%d.%m.%Y} без активации; монеты действуют "
                     f"до {b:%d.%m.%Y} 23:59 включительно; на любые покупки. Повторяется каждую неделю по вторникам "
                     f"({num}_1–{num}_4: 01, 08, 15, 22.12), сегмент один на весь декабрь")
            r[28], r[29] = f"{b:%d.%m.%Y} 23:59:00", "да"
            r[31] = f"До {b:%d.%m}. - {coins} монет к Новому году"
            r[32], r[33] = COUPON_SER.format(a=f"{a:%d.%m}", b=f"{b:%d.%m}"), CATALOG
            rows.append(r)
    for num, seg, _ in DISC:
        name = "Активируй 300р. на чек от 1500р."
        r = [""] * 37
        r[0], r[1], r[2], r[3] = "да", num, name, seg
        r[4], r[5], r[6], r[7] = 2026, 12, D(28).isocalendar()[1], "пн"
        r[8], r[9], r[10], r[11], r[12] = SER(D(28)), SER(D(31)), "PUSH", str(num), f"{num}_{name}"
        r[14], r[16], r[25] = name, 300, "Скидка X р. на чек"
        r[26] = ("Акцептная скидка 300р. на покупку от 1500р. в период акции 28.12–31.12 на все товары кроме акционных. "
                 "Применяется 1 раз за весь период акции")
        r[29], r[31], r[32], r[33] = "да", "До 31.12. - активируй 300р. на чек от 1500р.", COUPON_DISC, CATALOG
        rows.append(r)
    r = [""] * 37
    r[0], r[1], r[2], r[3] = "нет", BAL, "Баланс баллов", "Вся база: Новые, Активные и Активные LFL, Случайные, Отток, Спящие"
    r[4], r[5], r[6], r[7] = 2026, 12, D(31).isocalendar()[1], "чт"
    r[8], r[9], r[10], r[11], r[12] = SER(D(31)), SER(D(31)), "PUSH", str(BAL), f"{BAL}_Баланс баллов"
    r[25], r[27], r[33] = "Коммуникация", "все товары", CATALOG
    rows.append(r)
    return rows


def push_plan():
    """(дата, номер, msg, время, сегмент, название, экран, формулы_vlookup)"""
    out = []
    for num, seg, coins, tm in SERIES:
        name = f"Дарим {coins}р. монетами к Новому году"
        days = [d for a, _ in WAVES for d in (a, a + dt.timedelta(days=3))]   # вт и пт
        out += [(d, num, k, tm, seg, name, "dixyapp://app/catalog", False) for k, d in enumerate(days, start=1)]
    for num, seg, tm in DISC:
        out += [(d, num, k, tm, seg, "", "купон", True) for k, d in enumerate((D(28), D(30)), start=1)]
    out.append((D(31), BAL, 1, 10 / 24, "", "", "dixyapp://app/catalog", True))
    return sorted(out, key=lambda x: (x[0], ALL.index(x[1])))


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    bdir = Path(args[0]); bdir.mkdir(parents=True, exist_ok=True)
    dry = "--dry" in sys.argv
    ss = sc.get_spreadsheet()
    wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
    vo = wo.get_all_values(value_render_option="FORMULA")
    vp = wp.get_all_values(value_render_option="FORMULA")
    assert vo[0][36] == "Ограничения и комментарии" and vo[0][13] == "Примерное количество клиентов"
    assert vo[0][26] == "Механика для Manzana Online" and vo[0][33] == "Кнопка"
    assert vp[0][11] == "Номер промо" and vp[0][17] == "Экран - ссылка" and vp[0][8] == "Время"
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    sn = {str(n) for n in ALL}

    if "--counts" in sys.argv:   # дописать количество клиентов в записанные строки
        cnt = {a: int(b) for a, b in (l.split("\t") for l in open(sys.argv[sys.argv.index("--counts") + 1], encoding="utf-8") if l.strip())}
        assert set(cnt) == sn, f"в файле счётчиков нужны ровно {sorted(sn)}"
        upd = [{"range": f"N{i}", "values": [[cnt[str(r[1]).split('_')[0].strip()]]]}
               for i, r in enumerate(vo, start=1) if i > 1 and str(r[1]).split("_")[0].strip() in sn]
        assert len(upd) == 16, f"строк акций в CVM offline {len(upd)}, ждали 16"
        print("клиентов:", cnt)
        if not dry:
            (bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
            wo.batch_update(upd, value_input_option="USER_ENTERED")
            print("записано, бэкап", stamp)
        return

    assert not [r for r in vo[1:] if str(r[1]).split("_")[0].strip() in sn], "номера уже есть в CVM offline"
    assert not [r for r in vp[1:] if len(r) > 11 and str(r[11]).strip() in sn], "номера уже есть в PUSH"
    rows_o = offline_rows()
    o0 = first_empty(vo)
    p0 = first_empty(vp)
    rows_p = []
    for k, (d, num, msg, tm, seg, name, scr, vl) in enumerate(push_plan()):
        i = p0 + k
        head = ([f"=VLOOKUP(L{i};'CVM offline'!B:LO;3;FALSE)", f"=VLOOKUP(L{i};'CVM offline'!B:LO;10;FALSE)",
                 f"=VLOOKUP(L{i};'CVM offline'!B:LO;2;FALSE)"] if vl else [seg, "PUSH", name])
        rows_p.append(head + [f"=YEAR(H{i})", f"=MONTH(H{i})", f"=WEEKNUM(H{i};2)",
                              f"=VLOOKUP(WEEKDAY(H{i};2);'данные'!A:B;2;FALSE)", SER(d), tm,
                              f"=VLOOKUP(L{i};'CVM offline'!B:N;13;false)" if vl else "", "минус фрод", num, msg,
                              "", f"=LEN(N{i})", "", f"=LEN(P{i})", scr, "", ""])
    print(f"CVM offline: строки {o0}–{o0 + len(rows_o) - 1} ({len(rows_o)}); PUSH: строки {p0}–{p0 + len(rows_p) - 1} ({len(rows_p)})")
    for d, num, msg, tm, *_ in push_plan():
        print(f"  {d:%d.%m} {WD[d.weekday()]} {int(tm * 24):02d}:00  {num}  msg {msg}")
    if dry:
        print(rows_o[0]); print(rows_o[12]); print(rows_o[15]); print(rows_p[0]); return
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
    chk_o = wo.get_values(f"A{o0}:J{o0 + len(rows_o) - 1}")
    chk_p = wp.get_values(f"A{p0}:M{p0 + len(rows_p) - 1}")
    print("бэкап", stamp)
    for r in chk_o: print("  OFF", r)
    print("  PUSH первая", chk_p[0]); print("  PUSH последняя", chk_p[-1])


if __name__ == "__main__":
    main()
