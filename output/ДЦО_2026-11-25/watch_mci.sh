# ДЦО 25.11: ждать, пока MCI (185.130.112.179:1433) откроется для ru с нового адреса; затем PARSEONLY и запуск цепочки анализа.
cd "$(dirname "$0")"
for i in $(seq 1 720); do
  if timeout 30 ssh -o BatchMode=yes kz 'ssh ru "timeout 6 bash -c \"</dev/tcp/185.130.112.179/1433\""' 2>/dev/null; then
    echo "MCI открыта $(date +%H:%M:%S)"
    timeout 280 ssh -o BatchMode=yes kz 'ssh ru "docker exec -i cvm-api python -"' < parse25.py > parse25.out 2>&1
    cat parse25.out | tail -9
    if grep -q "PARSEONLY 7 of 7" parse25.out; then
      timeout 120 ssh -o BatchMode=yes kz 'ssh ru "docker exec -i cvm-api python -"' < launch25_run.py
      echo "цепочка запущена $(date +%H:%M:%S)"
    else
      echo "PARSEONLY не прошёл — цепочка не запущена"
    fi
    exit 0
  fi
  sleep 30
done
echo "MCI так и не открылась $(date +%H:%M:%S)"
