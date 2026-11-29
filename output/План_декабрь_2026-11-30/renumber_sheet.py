"""30.11.2026 (Елена: «поменяй номера — не используй занятые»): номера 101744–101750 → 102201–102207 в строках, записанных
dec_series_to_sheet.py. CVM offline: B (НОМЕР, у серий с _1…_4), L (Сегмент МС), M (Название МС); PUSH: L (Номер промо).
Строки ищутся по значениям; бэкап перед записью. Запуск: .venv/Scripts/python.exe <скрипт> <папка_бэкапа> [--dry]"""
import datetime as dt, json, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")
M = {str(101744 + i): str(102201 + i) for i in range(7)}
bdir = Path(sys.argv[1]); dry = "--dry" in sys.argv
ss = sc.get_spreadsheet(); wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
vo = wo.get_all_values(value_render_option="FORMULA"); vp = wp.get_all_values(value_render_option="FORMULA")
assert not [r for r in vo[1:] if str(r[1]).split("_")[0] in M.values()], "новые номера уже есть в CVM offline"
assert not [r for r in vp[1:] if len(r) > 11 and str(r[11]) in M.values()], "новые номера уже есть в PUSH"
upd_o, upd_p = [], []
for i, r in enumerate(vo, start=1):
    n = str(r[1]).split("_")[0]
    if i > 1 and n in M:
        nb = str(r[1]).replace(n, M[n], 1)
        upd_o.append({"range": f"B{i}", "values": [[nb]]})
        upd_o.append({"range": f"L{i}", "values": [[M[n]]]})
        upd_o.append({"range": f"M{i}", "values": [[str(r[12]).replace(n, M[n], 1)]]})
for i, r in enumerate(vp, start=1):
    if i > 1 and len(r) > 11 and str(r[11]) in M:
        upd_p.append({"range": f"L{i}", "values": [[int(M[str(r[11])])]]})
print("CVM offline строк", len(upd_o) // 3, "PUSH строк", len(upd_p))
assert len(upd_o) == 48 and len(upd_p) == 31
if dry: print(upd_o[:3], upd_p[:1]); sys.exit()
stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
(bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
(bdir / f"backup_push_{stamp}.json").write_text(json.dumps(vp, ensure_ascii=False), encoding="utf-8")
wo.batch_update(upd_o, value_input_option="USER_ENTERED"); wp.batch_update(upd_p, value_input_option="USER_ENTERED")
vo2 = wo.get_all_values(); vp2 = wp.get_all_values()
print("бэкап", stamp)
print("CVM offline:", [ (i, r[1], r[11], r[12][:40]) for i, r in enumerate(vo2, start=1) if r[1].split("_")[0] in M.values()][::5])
print("PUSH:", sorted({r[11] for r in vp2[1:] if len(r) > 11 and r[11] in M.values()}), "старых осталось:",
      len([r for r in vp2[1:] if len(r) > 11 and r[11] in M]) + len([r for r in vo2[1:] if r[1].split("_")[0] in M]))
