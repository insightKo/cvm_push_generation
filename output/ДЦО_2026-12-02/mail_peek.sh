set -eu
set -a; . /srv/cvm_portal/lists.env; set +a
docker run --rm -i --network app_default -e NOTIFY_SMTP_PASS --read-only --tmpfs /tmp:size=16m --cap-drop ALL \
  --security-opt no-new-privileges --memory 512m --entrypoint python cvm-dco-mail:latest - < /dev/stdin
