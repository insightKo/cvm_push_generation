# ru (mci-portal) после остановки ВМ 24–25.11.2026: что поднялось, что нет. Только чтение.
# Запуск: ssh kz 'ssh ru bash -s' < ru_after_restart.sh
echo "== uptime"; uptime; echo "== диск"; df -h / | tail -1; echo "== память"; free -m | sed -n 2p
echo "== контейнеры (все)"; docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Image}}' | sort
echo "== политика перезапуска"; docker ps -aq | xargs -r docker inspect --format '{{.Name}}\t{{.HostConfig.RestartPolicy.Name}}' | sed 's#^/##' | sort
echo "== не запущены"; docker ps -a --filter status=exited --filter status=created --filter status=dead --format '{{.Names}}\t{{.Status}}'
echo "== systemd с ошибкой"; systemctl --failed --no-legend --plain | head -20
echo "== порты"; ss -ltnp 2>/dev/null | awk 'NR>1{print $4}' | sort -u | tr '\n' ' '; echo
echo "== docker compose проекты"; docker compose ls 2>/dev/null
echo "== cron пользователя"; crontab -l 2>/dev/null | grep -v '^#' | grep -v '^$' | head -20
echo "== последние ошибки загрузки"; journalctl -b -p err --no-pager 2>/dev/null | tail -15
