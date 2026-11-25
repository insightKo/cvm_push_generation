# ДЦО 25.11: ждёт, когда с ru откроется SFTP обменника MCI (185.130.112.179:22), и сразу выкладывает CVM_DCO_20261125.sql.
cd "$(dirname "$0")/../.."
for i in $(seq 1 400); do
  if timeout 30 ssh -o BatchMode=yes kz 'ssh ru "timeout 6 bash -c \"</dev/tcp/185.130.112.179/22\""' 2>/dev/null; then
    echo "SFTP открыт $(date +%H:%M:%S)"
    timeout 300 bash output/exchange_upload.sh CVM_DCO_20261125.sql "Елена: ДЦО 25.11 — 48 акций 101644–101691, 661 337 клиентов (в срок по ритму + Большая закупка продуктов)" 2>&1 | tail -6
    exit 0
  fi
  sleep 30
done
echo "SFTP так и не открылся $(date +%H:%M:%S)"
