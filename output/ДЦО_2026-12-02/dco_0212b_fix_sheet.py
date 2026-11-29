"""ДЦО 02.12, добавка: снять 101726 (растворимый кофе не промотируем) из Google — удалить её строку в CVM offline и в PUSH
(строки записаны 30.11 dco_0212b_to_sheet.py), и обновить «Примерное количество клиентов» (N) у 34 акций по refs02b.tsv (раздача без 101726).
Перед правкой — бэкап обоих листов. Запуск: .venv/Scripts/python.exe "output/ДЦО_2026-12-02/dco_0212b_fix_sheet.py" [--dry]
"""
import datetime as dt, json, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")
H = Path(__file__).resolve().parent
ref = {a: int(b) for a, b in (l.split("\t") for l in (H / "refs02b.tsv").read_text(encoding="utf-8").split("\n") if l)}
assert len(ref) == 34 and "101726" not in ref
ss = sc.get_spreadsheet()
wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
vo = wo.get_all_values(value_render_option="FORMULA")
vp = wp.get_all_values(value_render_option="FORMULA")
stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
(H / "backup_sheet" / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
(H / "backup_sheet" / f"backup_push_{stamp}.json").write_text(json.dumps(vp, ensure_ascii=False), encoding="utf-8")
ro = [i for i, r in enumerate(vo, start=1) if len(r) > 1 and str(r[1]).strip() == "101726"]
rp = [i for i, r in enumerate(vp, start=1) if len(r) > 11 and str(r[11]).strip() == "101726"]
assert len(ro) == 1 and 652 <= ro[0] <= 686, ro
assert len(rp) == 1 and 1077 <= rp[0] <= 1111, rp
assert str(vo[ro[0] - 1][2]).startswith("ДЦО Кофе Нескафе Раф"), vo[ro[0] - 1][2]
print("удалить: CVM offline строка", ro[0], vo[ro[0] - 1][1:4], "| PUSH строка", rp[0], vp[rp[0] - 1][11])
if "--dry" in sys.argv:
    raise SystemExit
ss.batch_update({"requests": [
    {"deleteDimension": {"range": {"sheetId": wo.id, "dimension": "ROWS", "startIndex": ro[0] - 1, "endIndex": ro[0]}}},
    {"deleteDimension": {"range": {"sheetId": wp.id, "dimension": "ROWS", "startIndex": rp[0] - 1, "endIndex": rp[0]}}}]})
col = wo.col_values(2)
rows = {str(x).strip(): i for i, x in enumerate(col, start=1) if str(x).strip() in ref}
assert len(rows) == 34, len(rows)
wo.batch_update([{"range": f"N{i}", "values": [[ref[n]]]} for n, i in rows.items()], value_input_option="USER_ENTERED")
first, last = min(rows.values()), max(rows.values())
chk = wo.get_values(f"B{first}:N{last}")
print("CVM offline строки", first, last, "акций", len(chk), "клиентов", sum(int(str(r[12]).replace(" ", "").replace("\xa0", "")) for r in chk))
pc = wp.col_values(12)
pr = [i for i, x in enumerate(pc, start=1) if str(x).strip() in ref]
print("PUSH строки", min(pr), max(pr), "акций", len(pr), "| 101726 в листах:", "101726" in col, "101726" in [str(x).strip() for x in pc])
