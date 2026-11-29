import sys, re, collections
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc
sys.stdout.reconfigure(encoding="utf-8")
wp = sc.get_spreadsheet().worksheet(sc.SHEET_PUSH)
v = wp.get_all_values()
cnt = collections.Counter(); ex = {}
for r in v[1:]:
    t = r[13] if len(r) > 13 else ""
    for ch in re.findall(r"[\U0001F300-\U0001FAFF\u2600-\u27BF]", t):
        cnt[ch] += 1; ex.setdefault(ch, t)
for ch, n in cnt.most_common():
    print(ch, n, "|", ex[ch][:40])
print("--- последние 12 заголовков ДЦО 18.11:")
for r in v[957:969]:
    print(r[11], "|", r[13], "|", (r[15] if len(r) > 15 else "")[:120])
