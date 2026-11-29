\pset format unaligned
\pset fieldsep '\t'
\pset footer off
-- Формы ДЦО, действующие на 02.12 (ЦФО/СЗФО): по формам и периодам; последние письма.
select coalesce(form,'') form, coalesce(total_no,'') total_no, district, min(start_date) s, max(end_date) e, count(*) n, count(distinct sku) skus
  from cvm.dco_row
 where start_date <= date '2026-12-02' and end_date >= date '2026-12-02' and district in ('ЦФО','СЗФО')
 group by 1,2,3 order by 4,1,3;
select '--- письма с 24.11';
select id, received_at, left(coalesce(subject,''),80), left(coalesce(status,''),30) from cvm.dco_mail where received_at >= date '2026-11-24' order by id;
