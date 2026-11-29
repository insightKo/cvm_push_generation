import json, datetime, decimal, pyodbc
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=30); cn.timeout = 120
cur = cn.cursor()
def cv(v):
    if isinstance(v, decimal.Decimal): return float(v)
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    return v
cur.execute("""select * from dbo.I_CVM_EFFECT (nolock) where CHANNEL_ID = 0 and ([ID] between 101413 and 101474 or [ID] between 101538 and 101578)""")
cols = [d[0] for d in cur.description]
for r in cur.fetchmany(5000):
    print(json.dumps({c: cv(v) for c, v in zip(cols, r)}, ensure_ascii=False))
