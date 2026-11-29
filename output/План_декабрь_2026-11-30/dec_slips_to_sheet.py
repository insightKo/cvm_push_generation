"""Декабрь 2026 · слипы (решения Елены 30.11.2026) → Google «CVM offline» (без PUSH — канал slip).
  102229–102232 «Купон 50р. на любую покупку» — Активные и Активные LFL без PUSH/APP, каждую неделю ср–вт
    (02–08, 09–15, 16–22, 23–29.12), выборка каждую неделю новая (Елена: «выборка каждую неделю новая»);
  102233 «Купон 100р. на любую покупку» — Отток без PUSH/APP; 102234 «Купон 200р. на любую покупку» — Спящие без PUSH/APP;
    выдача со 02.12, купон до 31.12 (выдача прекращается 24.12, купон действует 7 дней).
Условия — как 101393 (октябрь): купон на любую покупку, 7 дней с даты выдачи, не более 2 применений в сутки; аудитория слипов —
клиенты без PUSH/APP (для них слип-чек — основной канал персональной коммуникации).
Запуск: .venv/Scripts/python.exe "output/План_декабрь_2026-11-30/dec_slips_to_sheet.py" <папка_бэкапа> [--dry]
"""
import datetime as dt, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")

D = lambda d: dt.date(2026, 12, d)
SER = lambda d: (d - dt.date(1899, 12, 30)).days
WD = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]
COND = ("Скидка по купону не применяется на социально значимые товары, алкоголь, табак, лотерейные билеты, а также к промотоварам "
        "по желтым ценникам. Скидка применяется к любому чеку. Не более 2 применений в сутки")
TXT = ("Купон* {v}р. на любую покупку\n\n(QR-код)\n\n*Купон действует при предъявлении купона и карты на 1 покупку в течение 7 дней "
       "с даты выдачи. Скидка по купону не суммируется с другими акциями, применяется наиболее выгодная скидка")
SEG_A = "Активные и Активные LFL без PUSH/APP (офлайн и омни) — новая выборка на неделю, КГ 5 %"
P = [(102229 + k, 50, SEG_A, a, a + dt.timedelta(days=6), a + dt.timedelta(days=6))
     for k, a in enumerate((D(2), D(9), D(16), D(23)))]
P += [(102233, 100, "Отток без PUSH/APP (офлайн и омни), КГ 10 %", D(2), D(31), D(24)),
      (102234, 200, "Спящие без PUSH/APP (офлайн и омни), КГ 10 %", D(2), D(31), D(24))]


def first_empty(v):
    return max(i for i, r in enumerate(v, start=1) if any(str(x).strip() for x in r)) + 1


def main():
    bdir = Path(sys.argv[1]); bdir.mkdir(parents=True, exist_ok=True)
    dry = "--dry" in sys.argv
    ss = sc.get_spreadsheet(); wo = ss.worksheet(sc.SHEET_CVM_OFFLINE)
    vo = wo.get_all_values(value_render_option="FORMULA")
    assert vo[0][26] == "Механика для Manzana Online" and vo[0][36] == "Ограничения и комментарии"
    sn = {str(p[0]) for p in P}
    assert not [r for r in vo[1:] if str(r[1]).split("_")[0].strip() in sn], "номера уже есть в CVM offline"
    rows = []
    for num, v, seg, a, b, stop in P:
        name = f"Купон {v}р. на любую покупку"
        r = [""] * 37
        r[0], r[1], r[2], r[3] = "да", num, name, seg
        r[4], r[5], r[6], r[7] = 2026, 12, a.isocalendar()[1], WD[a.weekday()]
        r[8], r[9], r[10], r[12] = SER(a), SER(b), "slip", f"{num}_{name}"
        if num <= 102232:
            r[14] = f"{name} в течение 7 дней. Выдача купонов {a:%d.%m}–{b:%d.%m}.2026 (ср–вт)"
            r[26] = f"Купон выдается после любой покупки {a:%d.%m}–{b:%d.%m}.2026, купон действует 7 дней. " + COND
        else:
            r[14] = f"{name} в течение 7 дней. Выдача купонов прекращается {stop:%d.%m}.2026, купон действует до 31.12.2026"
            r[26] = (f"Купон выдается после любой покупки в течение срока акции. Выдача купонов прекращается {stop:%d.%m}.2026, "
                     "купон действует 7 дней. " + COND)
        r[16], r[25], r[29], r[31], r[32] = v, "Купон X р. на покупку", "слип", name, TXT.format(v=v)
        rows.append(r)
    o0 = first_empty(vo)
    print(f"CVM offline: строки {o0}–{o0 + len(rows) - 1}")
    for r in rows: print(" ", r[1], r[2], r[3][:40], r[8], r[9])
    if dry: return
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    (bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
    wo.update(range_name=f"A{o0}:AK{o0 + len(rows) - 1}", values=rows, value_input_option="USER_ENTERED")
    ss.batch_update({"requests": [{"copyPaste": {
        "source": {"sheetId": wo.id, "startRowIndex": o0 - 2, "endRowIndex": o0 - 1, "startColumnIndex": 0, "endColumnIndex": 37},
        "destination": {"sheetId": wo.id, "startRowIndex": o0 - 1, "endRowIndex": o0 - 1 + len(rows), "startColumnIndex": 0, "endColumnIndex": 37},
        "pasteType": "PASTE_FORMAT"}}]})
    print("бэкап", stamp)
    for r in wo.get_values(f"A{o0}:K{o0 + len(rows) - 1}"): print("  OFF", r)


if __name__ == "__main__":
    main()
