"""30.11.2026: у акций пт/вс 102208–102227 и 102228 (все Активные и Новые) новые выборки из своего сегмента — текст «Сегмент» (CVM offline, колонка D). Бэкап перед записью.
Запуск: .venv/Scripts/python.exe <скрипт> <папка_бэкапа> [--dry]"""
import datetime as dt, json, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")
AN = "Активные, Активные LFL и Новые (офлайн и омни) — отдельная выборка, КГ 5 %"
SEG = {102208: AN, 102210: AN, 102228: AN,
       102209: "Отток, Спящие (офлайн и омни) — отдельная выборка, КГ 10 %",
       102211: "Отток, Спящие (офлайн и омни) — отдельная выборка, КГ 10 %"}
for n0 in (102212, 102216, 102220, 102224):
    SEG[n0] = AN
    SEG[n0 + 1] = "Случайные (офлайн и омни) — отдельная выборка, КГ 10 %"
    SEG[n0 + 2] = "Отток (офлайн и омни) — отдельная выборка, КГ 10 %"
    SEG[n0 + 3] = "Спящие (офлайн и омни) — отдельная выборка, КГ 10 %"
bdir = Path(sys.argv[1]); dry = "--dry" in sys.argv
ss = sc.get_spreadsheet(); wo = ss.worksheet(sc.SHEET_CVM_OFFLINE)
vo = wo.get_all_values(value_render_option="FORMULA")
assert vo[0][3] == "Сегмент"
upd = [{"range": f"D{i}", "values": [[SEG[int(r[1])]]]} for i, r in enumerate(vo, start=1)
       if i > 1 and str(r[1]).strip().isdigit() and int(r[1]) in SEG]
print("строк", len(upd)); assert len(upd) == 21
if dry: sys.exit()
stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
(bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
wo.batch_update(upd, value_input_option="USER_ENTERED"); print("записано, бэкап", stamp)
