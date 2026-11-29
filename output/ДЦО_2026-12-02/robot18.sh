set -eu
docker exec -i cvm-lists-db sh -c 'psql -U "$POSTGRES_USER" -d cvm_lists -At -F "	"' <<'SQL'
select '--- manzana 101579-101643 по статусам';
select status, count(*), min(id_promo), max(id_promo), min(at), max(at) from lists.manzana where id_promo between 101579 and 101643 group by 1;
select '--- 9 неотправленных и 2 соседних';
select id_promo, kind, item, left(name, 60), rows, status, left(coalesce(detail, ''), 200), at from lists.manzana
 where id_promo in (101579,101580,101581,101582,101583,101584,101585,101586,101603,101587,101604) order by id_promo, at;
select '--- promo cols';
select string_agg(column_name, ', ' order by ordinal_position) from information_schema.columns where table_schema='lists' and table_name='promo';
SQL
