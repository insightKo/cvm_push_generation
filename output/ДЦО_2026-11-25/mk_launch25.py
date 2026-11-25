# ДЦО 25.11: собирает launch25_run.py — кладёт в контейнер cvm-api (ru) скрипты eff_pull.py, aud25.py, eff_model_run.py
# в /tmp/dco2511 и запускает их цепочкой в фоне (eff_pull → aud25 → eff_model), журналы *.log рядом. Без кавычек в двойном ssh.
# Запуск: python mk_launch25.py && ssh kz 'ssh ru "docker exec -i cvm-api python -"' < launch25_run.py
# Ход:    ssh kz 'ssh ru "docker exec -i cvm-api python -"' < status25.py
import base64, pathlib
H = pathlib.Path(__file__).resolve().parent
files = {n: base64.b64encode((H / n).read_bytes()).decode() for n in ("eff_pull.py", "aud25.py", "eff_model_run.py")}
code = f'''
import base64, pathlib, subprocess, sys, os
W = pathlib.Path("/tmp/dco2511"); W.mkdir(exist_ok=True)
F = {files!r}
for n, b in F.items():
    (W / n).write_bytes(base64.b64decode(b))
busy = subprocess.run(["sh", "-c", "ps -eo args | grep -c '[d]co2511/'"], capture_output=True, text=True).stdout.strip()
if busy not in ("", "0"):
    print("уже идёт цепочка, второй раз не запускаю", busy); sys.exit(0)
py = sys.executable
chain = (f"cd {{W}} && {{py}} {{W}}/eff_pull.py > eff_pull.log 2>&1; "
         f"{{py}} {{W}}/aud25.py > aud25.log 2>&1; {{py}} {{W}}/eff_model_run.py > eff_model.log 2>&1; echo END > chain.done")
(W / "chain.done").unlink(missing_ok=True)
p = subprocess.Popen(["sh", "-c", chain], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     start_new_session=True, close_fds=True)
print("запущено, pid", p.pid, "файлы", sorted(F))
'''
(H / "launch25_run.py").write_text(code, encoding="utf-8")
(H / "status25.py").write_text('''
import pathlib, subprocess
W = pathlib.Path("/tmp/dco2511")
for n in ("eff_pull.log", "aud25.log", "eff_model.log", "chain.done"):
    f = W / n
    print("==", n, "есть" if f.exists() else "нет")
    if f.exists():
        print("\\n".join(f.read_text(errors="replace").splitlines()[-8:]))
print(subprocess.run(["sh", "-c", "ps -eo etime,args | grep '[d]co2511/'"], capture_output=True, text=True).stdout)
print(subprocess.run(["sh", "-c", "ls -la /tmp/dco2511"], capture_output=True, text=True).stdout)
''', encoding="utf-8")
print("ok", {n: len(b) for n, b in files.items()})
