set -eu
docker exec -i cvm-lists-db sh -c 'psql -U "$POSTGRES_USER" -d cvm_lists -v ON_ERROR_STOP=1 -q -c "drop table if exists lists.dco_20261202"'  </dev/null
docker exec cvm-api sh -c 'rm -f /tmp/dco0212/buy.csv /tmp/dco0212/dist.csv /tmp/dco0212/dco02.csv /tmp/dco0212/a.duckdb /tmp/dco0212/base.csv; ls -la /tmp/dco0212'
