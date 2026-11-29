import sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc
sys.stdout.reconfigure(encoding="utf-8")
ss = sc.get_spreadsheet()
wp, wo = ss.worksheet(sc.SHEET_PUSH), ss.worksheet(sc.SHEET_CVM_OFFLINE)
for r in (958, 1010, 1011, 1012, 1076):
    print("PUSH", r, wp.get_values(f"H{r}:L{r}"))
for r in (585, 586, 587, 651):
    print("CVM", r, wo.get_values(f"B{r}:J{r}"))
