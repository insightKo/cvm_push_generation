\pset format unaligned
\pset fieldsep '\t'
\pset footer off
-- ДЦО 02.12: письма с 24.11 (журнал загрузчика) и нераспознанное — только чтение.
select 'последнее письмо', max(received_at), 'последняя загрузка', max(loaded_at) from cvm.dco_mail;
select m.id, to_char(m.received_at, 'DD.MM HH24:MI'), m.kind, m.done, left(m.subject, 90), jsonb_array_length(m.problems) pr, count(r.id) rows_
  from cvm.dco_mail m left join cvm.dco_row r on r.mail_id = m.id
 where m.received_at >= date '2026-11-24'
 group by 1, 2, 3, 4, 5, 6, m.received_at order by m.received_at;
select '--- нераспознанное';
select m.id, to_char(m.received_at, 'DD.MM HH24:MI'), m.subject, left(m.problems::text, 1500)
  from cvm.dco_mail m where jsonb_array_length(m.problems) > 0 and m.received_at >= date '2026-11-24' order by m.received_at;
