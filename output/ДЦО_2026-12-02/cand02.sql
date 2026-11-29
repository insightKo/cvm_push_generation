\pset format unaligned
\pset fieldsep '\t'
\pset footer off
-- ДЦО 02.12 — кандидаты для пуша «свой товар ДЦО» (только чтение cvm.dco_row портала).
-- Действуют 02.12, ЦФО/СЗФО; механики «ПО КАРТЕ», «СКИДКА», «СКИДКА НА ВТОРОЙ…» (как 25.11); без акций лояльности, стоек, ТУК.
-- Письма ДИКСИ 26.11, которые загрузчик не разобрал (прочитаны 29.11, mail_peek2.out):
--   «закрыть текущее промо, последний день – 29.11 (70% на второй), с 30.11 новые» — 32 кода: строки этих товаров, начатые до 30.11, не берём;
--   «закрыть позиции в текущем промо ЦФО+СЗФО, последний день 28.11» — 8 кодов: строки, начатые до 29.11, не берём.
-- У товара в округе несколько строк — действует начатая последней (новые условия заменяют прежние, как форма 25.11).
with close29(sku) as (values ('2000645273'),('2000638495'),('2000563934'),('2000638494'),('2000574571'),('2000649432'),('2000643954'),
   ('2000554271'),('2000623975'),('DI00081048'),('2000001037'),('2000262217'),('2000630232'),('2000630233'),('2000659552'),('2000660400'),
   ('2000644811'),('2000298015'),('2000630436'),('2000630434'),('2000652831'),('2000653514'),('2000653512'),('2000574652'),('2000634751'),
   ('2000642916'),('2000646951'),('2000659553'),('2000657952'),('2000657953'),('2000632051'),('2000552891')),
close28(sku) as (values ('2000300666'),('2000539548'),('2000539549'),('2000541120'),('2000151864'),('2000539547'),('2000332665'),('2000599295')),
r as (
  select d.sku, d.district, upper(btrim(d.mechanic)) as mech, coalesce(d.n_plus_1, '') as n1, d.discount,
         d.price_regular, d.price_promo, d.start_date, d.end_date, d.name,
         coalesce(d.form, '') as form, coalesce(d.total_no, '') as total_no,
         coalesce(d.promo_type, '') as ptype, coalesce(d.promo_subtype, '') as psub
    from cvm.dco_row d
   where d.start_date <= date '2026-12-02' and d.end_date >= date '2026-12-02'
     and d.district in ('ЦФО', 'СЗФО')
     and not (d.sku in (select sku from close29) and d.start_date < date '2026-11-30')
     and not (d.sku in (select sku from close28) and d.start_date < date '2026-11-29')
     and coalesce(d.promo_type, '') not ilike 'Акция лояльности%'
     and coalesce(d.promo_type, '') not in ('Стойки', 'Товар У Кассира (ТУК)')
     and (upper(btrim(d.mechanic)) in ('ПО КАРТЕ', 'СКИДКА') or upper(btrim(d.mechanic)) like 'СКИДКА НА ВТОРОЙ%')
), l as (
  select r.*, max(r.start_date) over (partition by r.sku, r.district) as last_start from r
)
select l.sku, l.district, l.mech, l.n1, round(l.discount * 100) as disc, l.price_regular, l.price_promo,
       to_char(l.start_date, 'YYYY-MM-DD') s, to_char(l.end_date, 'YYYY-MM-DD') e, l.name, l.form, l.total_no, l.ptype, l.psub,
       a.cat, c.name as catname, a.grp, a.shops, a.checks
  from l
  left join cvm.live_assort a on a.sku = l.sku
  left join cvm.cvm_category c on c.id = a.cat
 where l.start_date = l.last_start
 order by a.grp, a.cat, a.checks desc nulls last, l.sku, l.district;
