# PARSEONLY любых SQL-файлов: делит по строкам GO, вшивает батчи base64 в parse_x25.py-подобный скрипт → stdout.
# Запуск: python mk_parse.py a.sql b.sql > run.py && ssh kz 'ssh ru "docker exec -i cvm-api python -"' < run.py
import sys, re, base64
S = {}
for f in sys.argv[1:]:
    t = open(f, encoding="utf-8").read()
    for i, b in enumerate(re.split(r"(?im)^\s*GO\s*$", t)):
        if b.strip():
            S[f"{f.split('/')[-1]}#{i}"] = base64.b64encode(b.encode()).decode()
body = open(__file__.replace("mk_parse.py", "parse_x25.py"), encoding="utf-8").read()
body = "\n".join(l for l in body.splitlines() if not l.startswith("S = "))
print("S = " + repr(S)); print(body)
