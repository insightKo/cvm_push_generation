# ДЦО 25.11 — где сейчас скрипт и списки (только чтение): обменник SFTP, I_PROMO / I_PROMO_OFFER 101644–101691, база списков (робот).
# Запуск: ssh kz 'ssh ru "docker exec -i cvm-api python -"' < state25.py
import subprocess, sys, json
sys.path.insert(0, "/srv/cvm_api")
W = "/tmp/st25"
sh = lambda c: subprocess.run(["sh", "-c", c], capture_output=True, text=True, timeout=120)
r = sh(f"""rm -rf {W}; mkdir -p {W}; cd {W}
ssh-keyscan -t ed25519 185.130.112.179 2>/dev/null > kh
printf 'ls -l\\nls -l done\\nget manifest.json m.json\\n' > b.txt
sftp -b b.txt -i /srv/cvm_api/.ssh/id_ed25519 -o UserKnownHostsFile=kh cvm-portal@185.130.112.179 2>&1""")
lines = r.stdout.splitlines()
print("== обменник: корень и done (строки с DCO / log / manifest)")
for l in lines:
    if any(k in l for k in ("DCO_2026112", "manifest", ".log", "sftp>")) or l.startswith("d"):
        print(" ", l)
try:
    print("== manifest:", [s["name"] for s in json.load(open(f"{W}/m.json", encoding="utf-8-sig"))["scripts"]])
except Exception as ex:
    print("== manifest не прочитан:", ex)

import pyodbc
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 120
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("select getdate()"); print("== MCI сейчас", cur.fetchone()[0])
cur.execute("""select count(*), count(distinct ID_PROMO), min(START_DATE), max(START_DATE)
 from I_PROMO (nolock) where ID_PROMO between 101644 and 101691 and ID_COMPANY = 1""")
print("== I_PROMO 101644–101691: строк, акций, старт min, старт max", list(cur.fetchone()))
cur.execute("""select CONTROL_GROUP, LOAD_TO_ML, LOAD_TO_MC, count(*), count(distinct ID_PROMO)
 from I_PROMO_OFFER (nolock) where ID_PROMO between 101644 and 101691 and ID_COMPANY = 1
 group by CONTROL_GROUP, LOAD_TO_ML, LOAD_TO_MC order by 1, 2, 3""")
print("== I_PROMO_OFFER 101644–101691: КГ, LOAD_TO_ML, LOAD_TO_MC, строк, акций")
for x in cur.fetchall():
    print(" ", list(x))

lp = sh("""docker ps --format '{{.Names}}' 2>/dev/null | head -1""")
print("== база списков (из cvm-api docker недоступен — смотреть отдельно)" if lp.returncode else "")
