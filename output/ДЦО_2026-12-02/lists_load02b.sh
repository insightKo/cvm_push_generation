set -euo pipefail
# ДЦО 02.12, добавка 35 акций: транспортная таблица раздачи (как lists.dco_20261202) — читает связанный сервер CVM_PORTAL под ролью mci
docker exec -i cvm-lists-db sh -c 'psql -U "$POSTGRES_USER" -d cvm_lists -v ON_ERROR_STOP=1 -q' <<'SQL'
drop table if exists lists.dco_20261202b;
create table lists.dco_20261202b (id_promo int not null, id_contact int not null primary key);
alter table lists.dco_20261202b owner to lists_owner;
grant select on lists.dco_20261202b to mci;
comment on table lists.dco_20261202b is 'ДЦО ср 02.12.2026 «свой товар», добавка: раздача 101709–101743 (клиент один раз, не из списков 101644–101708), читает скрипт обменника CVM_DCO_20261202b; удалить после записи в I_PROMO_OFFER';
SQL
docker exec cvm-api cat /tmp/dco0212b/dco02b.csv \
  | docker exec -i cvm-lists-db sh -c 'psql -U "$POSTGRES_USER" -d cvm_lists -v ON_ERROR_STOP=1 -q -c "\copy lists.dco_20261202b (id_promo, id_contact) from stdin with (format csv)"'
docker exec -i cvm-lists-db sh -c 'psql -U "$POSTGRES_USER" -d cvm_lists -At -F " "' <<'SQL'
select 'всего', count(*), count(distinct id_contact), count(distinct id_promo), min(id_promo), max(id_promo) from lists.dco_20261202b;
select 'mci select', has_table_privilege('mci', 'lists.dco_20261202b', 'SELECT');
SQL
