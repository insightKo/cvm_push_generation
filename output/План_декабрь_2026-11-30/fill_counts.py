"""Декабрь 2026: «Примерное количество клиентов» (CVM offline, колонка N) для акций 102201–102228 — клиенты на отправку
(I_PROMO_OFFER, CONTROL_GROUP = 0). Счётчики читаются через ru (контейнер cvm-api, только SELECT, nolock); строки серий _1…_4
получают число своей серии. Пишется только в строки, где номер есть в базе со списком; бэкап перед записью.
Запуск: .venv/Scripts/python.exe "output/План_декабрь_2026-11-30/fill_counts.py" <папка_бэкапа> [--dry]
"""
import datetime as dt, json, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc  # noqa: E402
sys.stdout.reconfigure(encoding="utf-8")

Q = '''import pyodbc, json
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=30); cur = cn.cursor()
cur.execute("select ID_PROMO, sum(case when CONTROL_GROUP = 0 then 1 else 0 end), sum(case when CONTROL_GROUP = 1 then 1 else 0 end) "
            "from dbo.I_PROMO_OFFER (nolock) where ID_PROMO between 102201 and 102228 group by ID_PROMO")
print(json.dumps({str(a): [int(b), int(c)] for a, b, c in cur.fetchall()}))
'''


def main():
    bdir = Path(sys.argv[1]); dry = "--dry" in sys.argv
    out = subprocess.run(["ssh", "kz", 'ssh ru "docker exec -i -w /srv/cvm_api cvm-api python -"'], input=Q.encode(),
                         capture_output=True, timeout=300)
    cnt = json.loads(out.stdout.decode().strip().splitlines()[-1])
    for k in sorted(cnt): print(f"  {k}: на отправку {cnt[k][0]:,}, КГ {cnt[k][1]:,}".replace(",", " "))
    missing = [str(n) for n in range(102201, 102229) if str(n) not in cnt]
    print("без списка:", ", ".join(missing) or "нет")
    ss = sc.get_spreadsheet(); wo = ss.worksheet(sc.SHEET_CVM_OFFLINE)
    vo = wo.get_all_values(value_render_option="FORMULA")
    assert vo[0][13] == "Примерное количество клиентов"
    upd = [{"range": f"N{i}", "values": [[cnt[str(r[1]).split('_')[0].strip()][0]]]}
           for i, r in enumerate(vo, start=1) if i > 1 and str(r[1]).split("_")[0].strip() in cnt]
    print("строк CVM offline к записи:", len(upd))
    if dry or not upd: return
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    (bdir / f"backup_cvm_offline_{stamp}.json").write_text(json.dumps(vo, ensure_ascii=False), encoding="utf-8")
    wo.batch_update(upd, value_input_option="USER_ENTERED")
    print("записано, бэкап", stamp)


if __name__ == "__main__":
    main()
