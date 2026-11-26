# Разовое ожидание выполнения CVM_PORTAL_ADDR_20261126 и CVM_DCO_20261125_CANCEL раннером обменника (до ~40 мин), затем
# удаление файла с паролем из done\. Запуск в контейнере cvm-api: ssh kz 'ssh ru "docker exec -i cvm-api sh -s"' < wait_pa.sh
W=/tmp/wpa; rm -rf $W; mkdir -p $W; cd $W
ssh-keyscan -t ed25519 185.130.112.179 2>/dev/null > kh
O="-i /srv/cvm_api/.ssh/id_ed25519 -o UserKnownHostsFile=$W/kh cvm-portal@185.130.112.179"
for i in $(seq 1 40); do
  printf 'get manifest.json m.json\nls -l done\nls -l\n' > b.txt
  rm -f m.json; sftp -b b.txt $O > ls.txt 2>&1
  [ -s m.json ] && ! grep -q 'CVM_PORTAL_ADDR_20261126\|CVM_DCO_20261125_CANCEL' m.json && break
  sleep 60
done
date -u; echo "manifest: $(tr -d '\n ' < m.json)"
grep 'CVM_PORTAL_ADDR\|DCO_20261125_CANCEL' ls.txt
F=$(grep -o '[0-9_]*CVM_PORTAL_ADDR_20261126.sql' ls.txt | grep '^2026' | head -1)
if [ -n "$F" ]; then
  printf "rm done/$F\nls done\n" > b2.txt
  sftp -b b2.txt $O > rm.txt 2>&1
  grep -v "^sftp>" rm.txt | grep -q "$F" && echo "НЕ удалён из done: $F" || echo "удалён из done: $F"
fi
cd /; rm -rf $W
