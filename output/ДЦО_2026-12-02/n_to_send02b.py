"""ДЦО 02.12, добавка: «Примерное количество клиентов» (N) в CVM offline для 101709–101743 = на отправку (ЦГ из I_PROMO_OFFER, send02b.tsv)
вместо раздачи, как n_to_send.py; строки находятся по номеру промо (колонка B), бэкап перед записью."""
import sys, json, datetime as dt
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc
sys.stdout.reconfigure(encoding="utf-8")
H = Path(__file__).resolve().parent
cnt = {a: int(b) for a, b in (l.split("\t") for l in (H / "send02b.tsv").read_text(encoding="utf-8").split("\n") if l)}
assert len(cnt) == 35
wo = sc.get_spreadsheet().worksheet(sc.SHEET_CVM_OFFLINE)
col = wo.col_values(2)
rows = [i for i, x in enumerate(col, start=1) if str(x).strip() in cnt]
first, last = rows[0], rows[-1]
assert len(rows) == 35 and last - first == 34, rows
v = wo.get_values(f"B{first}:N{last}")
(H / "backup_sheet" / f"backup_cvm_offline_N_{first}_{last}_{dt.datetime.now():%Y%m%d_%H%M%S}.json").write_text(json.dumps(v, ensure_ascii=False), encoding="utf-8")
assert [r[0] for r in v] == sorted(cnt), "номера строк не совпали"
wo.update(range_name=f"N{first}:N{last}", values=[[cnt[r[0]]] for r in v], value_input_option="USER_ENTERED")
print("строки", first, last, "записано", sum(cnt.values()), wo.get_values(f"N{first}:N{first + 1}"), wo.get_values(f"N{last}"))
