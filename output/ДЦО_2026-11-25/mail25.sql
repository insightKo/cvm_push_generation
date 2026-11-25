\pset format unaligned
\pset fieldsep '\t'
\pset footer off
-- ДЦО 25.11: всё ли из почты загружено — только чтение журнала загрузчика (cvm.dco_mail) и строк форм (cvm.dco_row).
select 'последнее письмо', max(received_at), 'последняя загрузка', max(loaded_at) from cvm.dco_mail;
-- письма за 3 недели по дням и видам; сколько в них нераспознанного
select received_at::date, kind, count(*), sum(jsonb_array_length(problems)) as problems
  from cvm.dco_mail where received_at >= now() - interval '21 days' group by 1, 2 order by 1, 2;
-- формы: сколько строк легло в cvm.dco_row, период
select m.id, to_char(m.received_at, 'DD.MM HH24:MI'), m.subject, count(r.id) as rows_, min(r.start_date), max(r.end_date)
  from cvm.dco_mail m left join cvm.dco_row r on r.mail_id = m.id
 where m.kind = 'form' and m.received_at >= now() - interval '21 days'
 group by 1, 2, 3, m.received_at order by m.received_at;
-- письма с нераспознанным или неприменённым — дословно
select m.id, to_char(m.received_at, 'DD.MM HH24:MI'), m.kind, m.subject, m.problems::text
  from cvm.dco_mail m where jsonb_array_length(m.problems) > 0 and m.received_at >= now() - interval '21 days' order by m.received_at;
-- действуют 25.11 (ЦФО/СЗФО): строк и товаров по формам
select r.form, count(*), count(distinct r.sku), min(r.start_date), max(r.end_date)
  from cvm.dco_row r where r.start_date <= date '2026-11-25' and r.end_date >= date '2026-11-25' and r.district in ('ЦФО', 'СЗФО')
 group by 1 order by 1;
