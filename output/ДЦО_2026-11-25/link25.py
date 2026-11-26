# Связанный сервер CVM_PORTAL из MCI после смены адреса ru (только чтение): отвечает ли и видит ли раздачу 25.11.
import sys, pyodbc
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
cn = pyodbc.connect(Settings.from_env().connection_string(), timeout=15, autocommit=True); cn.timeout = 60
cur = cn.cursor()
cur.execute("select data_source, provider, modify_date from sys.servers where name = 'CVM_PORTAL'"); print("== sys.servers", list(cur.fetchone() or []))
try:
    cur.execute("select * from openquery(CVM_PORTAL, 'select count(*) as n from lists.dco_20261125')"); print("== OPENQUERY ok, строк раздачи", cur.fetchone()[0])
except Exception as ex:
    print("== OPENQUERY ошибка:", str(ex)[:300])
