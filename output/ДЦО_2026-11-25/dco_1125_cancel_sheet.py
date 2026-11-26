"""ДЦО 25.11.2026 не запускается (Елена 26.11, «2 а»): строки акций 101644–101691 убираются из «CVM offline» и PUSH.
Перед удалением — бэкап обоих листов (значения и формулы) в папку бэкапа. Удаляются только строки, где номер промо 101644–101691:
в CVM offline — столбец B (номер или «номер_…»), в PUSH — столбец L; должно быть ровно 48 и 48, иначе стоп без изменений.
Запуск: .venv/Scripts/python.exe "output/ДЦО_2026-11-25/dco_1125_cancel_sheet.py" <папка_бэкапа> [--dry]
"""
import datetime as dt, json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")
NUMS = {str(n) for n in range(101644, 101692)}


def batch_delete(ss, ws, rows):
    ss.batch_update({"requests": [{"deleteDimension": {"range": {"sheetId": ws.id, "dimension": "ROWS", "startIndex": r - 1, "endIndex": r}}}
                                  for r in sorted(rows, reverse=True)]})


def main():
    bdir = Path(sys.argv[1]); bdir.mkdir(parents=True, exist_ok=True)
    dry = "--dry" in sys.argv
    ss = sc.get_spreadsheet()
    wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
    vo = wo.get_all_values(value_render_option="FORMULA")
    vp = wp.get_all_values(value_render_option="FORMULA")
    assert vp[0][11] == "Номер промо", vp[0][11]
    ro = [i for i, r in enumerate(vo, start=1) if i > 1 and len(r) > 1 and str(r[1]).split("_")[0].strip() in NUMS]
    rp = [i for i, r in enumerate(vp, start=1) if i > 1 and len(r) > 11 and str(r[11]).strip() in NUMS]
    print("CVM offline:", len(ro), "строк", ro[:1], "…", ro[-1:], "| PUSH:", len(rp), "строк", rp[:1], "…", rp[-1:])
    assert len(ro) == 48 and len({str(vo[i - 1][1]).split("_")[0].strip() for i in ro}) == 48, "в CVM offline не ровно 48 акций"
    assert len(rp) == 48 and len({str(vp[i - 1][11]).strip() for i in rp}) == 48, "в PUSH не ровно 48 строк"
    for i in rp:
        print("  PUSH", i, vp[i - 1][11], "|", str(vp[i - 1][8])[:8], "| заголовок:", str(vp[i - 1][12] if len(vp[i - 1]) > 12 else "")[:40])
    if dry:
        print("--dry: ничего не удалено"); return
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    (bdir / f"cancel_backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
    (bdir / f"cancel_backup_push_{stamp}.json").write_text(json.dumps(vp, ensure_ascii=False), encoding="utf-8")
    vo_val = wo.get_all_values(); vp_val = wp.get_all_values()
    (bdir / f"cancel_backup_cvm_offline_values_{stamp}.json").write_text(json.dumps(vo_val, ensure_ascii=False), encoding="utf-8")
    (bdir / f"cancel_backup_push_values_{stamp}.json").write_text(json.dumps(vp_val, ensure_ascii=False), encoding="utf-8")
    batch_delete(ss, wp, rp)
    batch_delete(ss, wo, ro)
    left_o = [r for r in wo.get_all_values()[1:] if len(r) > 1 and str(r[1]).split("_")[0].strip() in NUMS]
    left_p = [r for r in wp.get_all_values()[1:] if len(r) > 11 and str(r[11]).strip() in NUMS]
    print("удалено; осталось с номерами 101644–101691: CVM offline", len(left_o), "PUSH", len(left_p), "; бэкап", stamp)


if __name__ == "__main__":
    main()
