"""Декабрь 2026: файл слипов на согласование и расчёт КД по воскресным процентным акциям (решения Елены 30.11.2026).

1) «Купоны на slip — 02.12-31.12.docx» — формат и формулы как output/build_slip_oct.py (октябрь):
   Доп ТО = (3 % − 1 %) × клиентов × 459 ₽; скидка = 3 % × клиентов × номинал; PL = Доп ТО × 30 % − скидка;
   бумага = клиентов × 150 000 / 6 450 000. Клиенты — без PUSH/APP, минус ГКГ и фрод (замер 30.11), за вычетом КГ (5 % / 10 %).
2) «расчет_КД_декабрь_воскресенья.xlsx» — как output/build_kd_november.py: Доп ТО = клиенты × отклик × 900 ₽;
   скидка 20 % на категорию — отклик 0,05 %, скидка = 20 % × клиенты × отклик × средняя стоимость закупки (AVG_PRICE,
   взвешенная по COUNT_CHECK, data/ассортимент.xlsx); PL = (Доп ТО × 30 % − скидка) / 1,15.
   Клиенты до сборки списков — оценка: база с пушем 30.11 за вычетом КГ акции (Активные и Новые 5 %; Случайные, Отток,
   Спящие — клиенты серии без её КГ 10 % и своя КГ 10 %).
Запуск: .venv/Scripts/python.exe "output/План_декабрь_2026-11-30/build_slip_kd_dec.py"
"""
import collections
import datetime as dt
import sys
from pathlib import Path

import openpyxl
from docx import Document
from docx.shared import Pt
from openpyxl.styles import Alignment, Font

ROOT = Path(__file__).resolve().parents[2]
OUTD = Path(__file__).resolve().parent
sys.stdout.reconfigure(encoding="utf-8")
NBSP = " "
rub = lambda x: f"{int(round(x)):,}".replace(",", NBSP)
mln = lambda x: f"{x / 1e6:.2f}".replace(".", ",")

# ---------- 1. слипы
SLIP_AUD = {"act": 2_489_303, "out": 929_497, "slp": 3_101_491}      # без PUSH/APP, минус ГКГ и фрод, 30.11
CHECK, RESP, CANN, MARGIN = 459, 0.03, 0.01, 0.30
slips = []
for k, (a, b) in enumerate((("02.12.", "08.12."), ("09.12.", "15.12."), ("16.12.", "22.12."), ("23.12.", "29.12."))):
    slips.append((102229 + k, "Купон 50р. на любую покупку", a, b, "Активные и Активные LFL без PUSH/APP", 50, round(SLIP_AUD["act"] * 0.95)))
slips.append((102233, "Купон 100р. на любую покупку", "02.12.", "31.12.", "Отток без PUSH/APP", 100, round(SLIP_AUD["out"] * 0.90)))
slips.append((102234, "Купон 200р. на любую покупку", "02.12.", "31.12.", "Спящие без PUSH/APP", 200, round(SLIP_AUD["slp"] * 0.90)))
table = []
for n, name, a, b, seg, v, cl in slips:
    dop = (RESP - CANN) * cl * CHECK; disc = RESP * cl * v; pl = dop * MARGIN - disc; paper = cl * 150_000 / 6_450_000
    table.append((n, name, a, b, seg, cl, f"{v} ₽", dop, disc, pl, paper))
S = lambda i: sum(t[i] for t in table)

doc = Document(); st = doc.styles["Normal"].font; st.name = "Calibri"; st.size = Pt(11)
def p(text, bold=False, size=11):
    par = doc.add_paragraph(); r = par.add_run(text); r.bold = bold; r.font.size = Pt(size); return par
p("Акции с использованием канала: слип-чек. 02.12–31.12.2026", bold=True, size=14)
p("Целевая аудитория: офлайн-клиенты ДИКСИ, для которых слип-чек — основной канал персональной коммуникации (без приложения "
  "и PUSH): Активные и Активные LFL — купон 50р. каждую неделю, Отток — купон 100р., Спящие — купон 200р.")
p("Цели:")
for g in ["дополнительный трафик по Активным (купон 50р. на любую покупку, новая выборка каждую неделю)",
          "возврат Оттока и Спящих перед Новым годом (купон 100р. и 200р. на любую покупку)",
          "повторная покупка в течение 7 дней после выдачи слип-чека"]:
    doc.add_paragraph(g, style="List Bullet")
p("Даты: Активные — каждую неделю со среды по вторник (02–08, 09–15, 16–22, 23–29.12), купон действует 7 дней с даты выдачи. "
  "Отток и Спящие — выдача с 02.12, выдача прекращается 24.12, купон действует 7 дней (до 31.12).")
p("Механика: за период акции после любой покупки клиенту выдаётся слип-чек с QR-купоном (применяется при предъявлении купона "
  "и карты на 1 покупку в течение 7 дней); не более 2 применений в сутки; не действует на социально значимые товары, алкоголь, "
  "табак, лотерейные билеты и промотовары по жёлтым ценникам; не суммируется с другими акциями — применяется наиболее выгодная.")
p(f"Затраты на коммуникацию на чеках: {round(S(10) / 1000)} тыс ₽")
p("Планируемый эффект:")
p(f"+{mln(S(7))} млн ₽ (Доп ТО); PL {'+' if S(9) >= 0 else '−'}{mln(abs(S(9)))} млн ₽", bold=True)
doc.add_paragraph()
headers = ["НОМЕР", "Название промо", "Старт", "Финиш", "Сегмент МС", "Клиентов", "отклик, %", "Каннибал., %", "Скидка (купон)",
           "Доп ТО, ₽", "Скидка, ₽", "PL, ₽", "Бумага, ₽"]
t = doc.add_table(rows=1, cols=len(headers)); t.style = "Light Grid Accent 1"
for i, h in enumerate(headers):
    c = t.rows[0].cells[i].paragraphs[0].add_run(h); c.bold = True; c.font.size = Pt(8)
for n, name, a, b, seg, cl, coupon, dop, disc, pl, paper in table:
    cells = t.add_row().cells
    for i, v in enumerate([str(n), name, a, b, seg, rub(cl), "3%", "1%", coupon, rub(dop), rub(disc), rub(pl), rub(paper)]):
        run = cells[i].paragraphs[0].add_run(v); run.font.size = Pt(8)
cells = t.add_row().cells
for i, v in enumerate(["", "ИТОГО", "", "", "", "", "", "", "", rub(S(7)), rub(S(8)), rub(S(9)), rub(S(10))]):
    run = cells[i].paragraphs[0].add_run(v); run.bold = True; run.font.size = Pt(8)
doc.add_paragraph()
p("Численность — клиенты без приложения и PUSH на 30.11.2026 (минус глобальная КГ и фрод) за вычетом контрольной группы "
  "(Активные 5 %, Отток и Спящие 10 %); у Активных выборка обновляется каждую неделю.", size=9)
slip_out = OUTD / "Купоны на slip — 02.12-31.12.docx"
doc.save(slip_out); print("SAVED:", slip_out)
for x in table: print(f"  {x[0]} {x[1]:30} клиентов {rub(x[5]):>10}  ДопТО {rub(x[7]):>11}  скидка {rub(x[8]):>10}  PL {rub(x[9]):>11}")

# ---------- 2. расчёт КД: воскресные процентные акции
wb = openpyxl.load_workbook(ROOT / "data" / "ассортимент.xlsx", read_only=True)
by_cat = collections.defaultdict(list)
for r in wb["Лист1"].iter_rows(min_row=2, values_only=True):
    if r[2]:
        by_cat[str(r[3])].append(r)
def avg_price(rows):
    cc = sum(r[7] or 0 for r in rows)
    return round(sum((r[10] or 0) * (r[7] or 0) for r in rows) / cc) if cc else None
CAVIAR = ["66040102", "66040101", "66040103", "66040105", "66040106", "66040104"]
MAYO = ["62013001", "62013002", "66060101", "66060102"]
SEGS = [("Активные, Активные LFL и Новые", round(2_860_460 * 0.95)),
        ("Случайные", round(903_925 * 0.9 * 0.9)), ("Отток", round(873_306 * 0.9 * 0.9)), ("Спящие", round(714_273 * 0.9 * 0.9))]
GROUPS = [(102216, "Активируй 20% на икру", dt.datetime(2026, 12, 20), "икра лососевая, рыбная и имитированная", CAVIAR),
          (102224, "Активируй 20% на майонез", dt.datetime(2026, 12, 27), "майонез и майонезные соусы", MAYO)]
wb2 = openpyxl.Workbook(); ws = wb2.active; ws.title = "декабрь, воскресенья"
head = ["НОМЕР", "Название промо", "Сегмент", "Старт акции", "Окончание акции", "Канал", "Категория", "Кол-во клиентов", "Отклик, %",
        "Доп ТО, р.", "Скидка, р.", "Скидка в категории, р.", "PL, р.", "Коды категорий", "Средняя стоимость закупки, ₽", "SKU в подборке"]
ws.append(head)
for cell in ws[1]:
    cell.font = Font(bold=True); cell.alignment = Alignment(wrap_text=True, vertical="top")
i = 1
for n0, name, d, cat, codes in GROUPS:
    rows = [x for k in codes for x in by_cat[k]]
    avg, sku = avg_price(rows), len({x[2] for x in rows if (x[6] or 0) >= 300})
    for k, (seg, cl) in enumerate(SEGS):
        i += 1
        ws.append([n0 + k, name, seg, d, d, "PUSH", cat, cl, 0.0005, f"=H{i}*I{i}*900", f"=L{i}", f"=20%*H{i}*I{i}*O{i}",
                   f"=(J{i}*0.3-K{i})/1.15", ", ".join(codes), avg, sku])
        for col in (4, 5): ws.cell(i, col).number_format = "DD.MM.YYYY"
        for col in (8, 10, 11, 12, 13): ws.cell(i, col).number_format = "#,##0"
        ws.cell(i, 9).number_format = "0.00%"
    print(f"  {name}: средняя стоимость закупки {avg} ₽, SKU {sku}")
i += 1
ws.append(["", "ИТОГО", "", None, None, "", "", f"=SUM(H2:H{i-1})", None, f"=SUM(J2:J{i-1})", f"=SUM(K2:K{i-1})", f"=SUM(L2:L{i-1})", f"=SUM(M2:M{i-1})"])
for col in (8, 10, 11, 12, 13): ws.cell(i, col).number_format = "#,##0"
for cell in ws[i]: cell.font = Font(bold=True)
for col, w in {"A": 10, "B": 30, "C": 32, "D": 12, "E": 12, "F": 7, "G": 30, "H": 12, "I": 8, "J": 12, "K": 11, "L": 11, "M": 11, "N": 30, "O": 12, "P": 9}.items():
    ws.column_dimensions[col].width = w
ws.freeze_panes = "A2"
kd_out = OUTD / "расчет_КД_декабрь_воскресенья.xlsx"
wb2.save(kd_out); print("SAVED:", kd_out)
