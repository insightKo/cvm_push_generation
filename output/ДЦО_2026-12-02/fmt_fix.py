"""ДЦО 02.12: формат строк PUSH 1012–1076 = формат строки 958 (ДЦО 18.11): дата датой, время временем. Значения не меняются."""
import sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]; sys.path.insert(0, str(ROOT))
import sheets_client as sc
sys.stdout.reconfigure(encoding="utf-8")
ss = sc.get_spreadsheet(); wp = ss.worksheet(sc.SHEET_PUSH)
assert wp.get_values("L958")[0][0] == "101635" and wp.get_values("L1012")[0][0] == "101644" and wp.get_values("L1076")[0][0] == "101708"
ss.batch_update({"requests": [{"copyPaste": {
    "source": {"sheetId": wp.id, "startRowIndex": 957, "endRowIndex": 958, "startColumnIndex": 0, "endColumnIndex": 20},
    "destination": {"sheetId": wp.id, "startRowIndex": 1011, "endRowIndex": 1076, "startColumnIndex": 0, "endColumnIndex": 20},
    "pasteType": "PASTE_FORMAT"}}]})
print(wp.get_values("H1012:L1012"), wp.get_values("H1076:L1076"))
