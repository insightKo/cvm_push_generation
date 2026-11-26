#!/bin/bash
# Выкладка в обменник MCI скрипта с паролем пользователя mci (связанный сервер CVM_PORTAL).
# В файле — заглушка в строке «DECLARE @password nvarchar(128) = N'ВСТАВЬТЕ_ПАРОЛЬ';». Пароль подставляется на ru из
# /srv/cvm_portal/lists-db/mci.env (MCI_PASSWORD) — на этот компьютер, на kz и в git он не попадает; готовый файл (UTF-16 LE с BOM)
# пишется сразу во временную папку контейнера cvm-api и после выкладки по SFTP удаляется. Дальше — как exchange_upload.sh:
# файл в конец manifest.json. После выполнения раннером файл нужно удалить из done\ (в нём пароль).
# Запуск: bash output/exchange_upload_mci_pw.sh <файл.sql> "<кто и зачем>"
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
NAME="$1"; WHY="$2"
SQL="$DIR/$NAME"
LINE="DECLARE @password nvarchar(128) = N'ВСТАВЬТЕ_ПАРОЛЬ';"
[ -f "$SQL" ] || { echo "Нет файла $SQL"; exit 1; }
[ "$(grep -cF "$LINE" "$SQL")" = "1" ] || { echo "В файле нет ровно одной строки-заглушки пароля — стоп"; exit 1; }
EXPECTED_KEY='SHA256:vv6HrusUM0LeV8Q+4PKVQHs97+/EbgJ7vOO5clUSetk'
W=/tmp/xu_$$
T=/tmp/tpl_$$.sql
run() { ssh kz "ssh ru \"docker exec -i cvm-api sh -c '$1'\""; }

run "rm -rf $W; mkdir -p $W; ssh-keyscan -t ed25519 185.130.112.179 2>/dev/null > $W/kh; ssh-keygen -lf $W/kh" </dev/null \
  | grep -q "$EXPECTED_KEY" || { echo 'Ключ сервера обменника не совпал — стоп'; exit 1; }
ssh kz "ssh ru 'cat > $T'" < "$SQL"
SUB="$(mktemp).py"
cat > "$SUB" <<'PY'
import sys
pw = None
for l in open("/srv/cvm_portal/lists-db/mci.env", encoding="utf-8"):
    if l.startswith("MCI_PASSWORD="):
        pw = l.rstrip("\r\n").split("=", 1)[1]
        if len(pw) >= 2 and pw[0] == pw[-1] and pw[0] in "\"'":
            pw = pw[1:-1]
if not pw:
    sys.exit("нет MCI_PASSWORD в mci.env")
if "$(" in pw:
    sys.exit("в пароле есть «$(» — sqlcmd примет за переменную; стоп")
line = "DECLARE @password nvarchar(128) = N'ВСТАВЬТЕ_ПАРОЛЬ';"
t = open(sys.argv[1], encoding="utf-8").read()
if t.count(line) != 1:
    sys.exit("нет строки-заглушки")
t = t.replace(line, "DECLARE @password nvarchar(128) = N'" + pw.replace("'", "''") + "';", 1)
sys.stdout.buffer.write(b"\xff\xfe" + t.encode("utf-16-le"))
PY
ssh kz "ssh ru 'set -o pipefail; python3 - $T | docker exec -i cvm-api sh -c \"cat > $W/$NAME\"; rc=\$?; rm -f $T; exit \$rc'" < "$SUB"
rm -f "$SUB"
cat > "$SUB" <<PY
import json, sys, datetime, subprocess
W, name, why = "$W", "$NAME", """$WHY"""
sha = subprocess.check_output(["sha256sum", f"{W}/{name}"]).decode()[:64]
m = json.load(open(f"{W}/manifest.json", encoding="utf-8-sig"))
m["scripts"] = [s for s in m["scripts"] if s["name"] != name] + [{"name": name, "sha256": sha}]
m["publishedAt"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
m["publishedBy"] = why
json.dump(m, open(f"{W}/manifest.new.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("sha256", sha)
PY
run "cat > $W/m.py" < "$SUB"
cat > "$SUB.sh" <<SH
set -e
trap 'rm -rf $W' EXIT
cd $W
printf 'get manifest.json $W/manifest.json
' > b1.txt
sftp -b b1.txt -i /srv/cvm_api/.ssh/id_ed25519 -o UserKnownHostsFile=$W/kh cvm-portal@185.130.112.179 >/dev/null
python3 m.py
printf 'put $NAME $NAME
put manifest.new.json manifest.json
get manifest.json $W/check.json
' > b2.txt
sftp -b b2.txt -i /srv/cvm_api/.ssh/id_ed25519 -o UserKnownHostsFile=$W/kh cvm-portal@185.130.112.179 >/dev/null
python3 -c 'import json; print("В манифесте:", ", ".join(s["name"] for s in json.load(open("$W/check.json", encoding="utf-8-sig"))["scripts"]))'
SH
run "cat > $W/up.sh" < "$SUB.sh"
rm -f "$SUB" "$SUB.sh"
run "sh $W/up.sh" </dev/null
echo "Выложено: $NAME"
