"""30.11.2026 Елена: «сделай повторным им на чт вместо пт» — повтор серий 102201–102203 (Случайные, Отток, Спящие) с пятниц
04, 11, 18, 25.12 на четверги 03, 10, 17, 24.12 (в пятницы у них пуши акций недели). PUSH: колонка H (Дата); бэкап перед записью.
Запуск: .venv/Scripts/python.exe <скрипт> <папка_бэкапа> [--dry]"""
import datetime as dt, json, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")
SER = lambda d: (d - dt.date(1899, 12, 30)).days
MOVE = {SER(dt.date(2026, 12, d)): SER(dt.date(2026, 12, d - 1)) for d in (4, 11, 18, 25)}
bdir = Path(sys.argv[1]); dry = "--dry" in sys.argv
ss = sc.get_spreadsheet(); wp = ss.worksheet(sc.SHEET_PUSH)
vp = wp.get_all_values(value_render_option="UNFORMATTED_VALUE")
assert vp[0][7] == "Дата" and vp[0][11] == "Номер промо"
upd = [{"range": f"H{i}", "values": [[MOVE[r[7]]]]} for i, r in enumerate(vp, start=1)
       if i > 1 and len(r) > 11 and str(r[11]) in ("102201", "102202", "102203") and r[7] in MOVE]
print("строк к переносу", len(upd)); assert len(upd) == 12
if dry: sys.exit()
stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
(bdir / f"backup_push_{stamp}.json").write_text(json.dumps(vp, ensure_ascii=False), encoding="utf-8")
wp.batch_update(upd, value_input_option="USER_ENTERED")
chk = wp.get_all_values()
print("бэкап", stamp)
for r in chk[1:]:
    if len(r) > 12 and r[11] in ("102201", "102202", "102203"): print(" ", r[11], r[12], r[7], r[6], r[8])
