"""ДЦО 02.12: только чтение Google — отправки PUSH 30.11–06.12 и последние номера акций в CVM offline."""
import sys, re
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc
sys.stdout.reconfigure(encoding="utf-8")
ss = sc.get_spreadsheet()
wo, wp = ss.worksheet(sc.SHEET_CVM_OFFLINE), ss.worksheet(sc.SHEET_PUSH)
vp = wp.get_all_values(value_render_option="UNFORMATTED_VALUE")
vo = wo.get_all_values(value_render_option="UNFORMATTED_VALUE")
print("PUSH строк", len(vp), "CVM offline строк", len(vo))
for i, r in enumerate(vp[1:], start=2):
    d = r[7] if len(r) > 7 else ""
    if isinstance(d, (int, float)) and 46356 <= d <= 46361:
        t = r[8] if len(r) > 8 else ""
        tm = f"{int(round(t*1440))//60:02d}:{int(round(t*1440))%60:02d}" if isinstance(t, (int, float)) and t else str(t)
        print(i, "дата", int(d) - 46325 + 30 if int(d) <= 46356 else f"{int(d)-46355:02d}.12", tm, "|", r[0], "|", r[2] if len(r) > 2 else "", "|", r[9] if len(r) > 9 else "", "|", r[10], "|", r[11], "|", str(r[13])[:40] if len(r) > 13 else "")
nums = []
for r in vo[1:]:
    m = re.match(r"\s*(\d{6})", str(r[1]))
    if m: nums.append(int(m.group(1)))
print("CVM offline: макс номер", max(nums), "последние", sorted(set(nums))[-12:])
print("хвост CVM offline:", [ (len(vo)-k, vo[-k][1], str(vo[-k][2])[:40], vo[-k][8]) for k in range(1, 6)])
