-- CVM · декабрь 2026 · 3-я и 4-я недели и предновогодняя скидка низкочастотным (решения Елены 30.11.2026).
-- Каждая акция — отдельно по сегментам («акции раздели, чтобы списки были разные и посмотреть эффективность отдельно»);
-- список — копия месячного списка своего сегмента вместе с КГ («сегмент … один и тот же до конца месяца»):
--   Активные, Активные LFL и Новые ← 102208 · Случайные ← 102201 · Отток ← 102202 · Спящие ← 102203.
--   102212–102215 пт 18.12 «Активируй 20% на конфеты в коробках и шоколад» — механика 4;
--   102216–102219 вс 20.12 «Активируй 20% на икру» — механика 4;
--   102220–102223 пт–вс 25–27.12 «Активируй 20% кешбэка на игристое» — механика 16;
--   102224–102227 вс 27.12 «Активируй 20% на майонез» — механика 4;
--   102228 28–31.12 «Активируй 100р. на чек от 1500р.» — механика 14; часть списка 102208 (ЦГ и КГ): низкочастотные —
--     I_CVM_CONTACT SEGMENT 1–3, VISITS 1–3 за 6 недель (как 101426, ч. 1).
-- LOAD_TO_ML = 0 (акции с выгодой в Manzana Online), LOAD_TO_MC = 1 (PUSH). Период «после»: финиш + 1 … финиш + 4.
--
-- Скрипт для обменника (CVM_API_nightly повторяет до успеха): шапки — только отсутствующие (номер занят другой акцией —
--   ошибка 16, ничего не пишется); нет списков-источников (их пишут CVM_102201_102207.sql и CVM_102208_102211.sql) —
--   ошибка 16, раннер повторит; списки уже есть хотя бы у одной из 17 акций — копия пропускается (пишутся все сразу).

SET QUOTED_IDENTIFIER ON
SET ANSI_NULLS ON
SET ANSI_WARNINGS ON
SET ARITHABORT ON
SET NOCOUNT ON
SET XACT_ABORT ON
GO

USE mci_model
GO


-- ==================================================================================
-- 1. ШАПКИ В I_PROMO (заводятся только отсутствующие)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-31'
begin
	raiserror(N'102212–102228: акции прошли — шапки не заводятся, файл можно убрать из папки', 10, 1)
	return
end

drop table if exists #g
select *
into #g
from (values	-- первый номер, название, имя для ML без номера, старт, финиш, конец «после», механика
	  (102212, N'Активируй 20% на конфеты в коробках и шоколад', N'20 конфеты коробках шоколад', cast('2026-12-18' as date), cast('2026-12-18' as date), cast('2026-12-22' as date), 4)
	, (102216, N'Активируй 20% на икру', N'20 икру', '2026-12-20', '2026-12-20', '2026-12-24', 4)
	, (102220, N'Активируй 20% кешбэка на игристое', N'20 кешбэка игристое', '2026-12-25', '2026-12-27', '2026-12-31', 16)
	, (102224, N'Активируй 20% на майонез', N'20 майонез', '2026-12-27', '2026-12-27', '2026-12-31', 4)
) as v (N0, PROMO_NAME, ML, D, FD, AFTER_TO, ID_MECH)

drop table if exists #s
select *
into #s
from (values	-- сдвиг номера, сегмент, ID_SEGMENT, список-источник
	  (0, N'Активные, Новые', 4, 102208)
	, (1, N'Случайные', 12, 102201)
	, (2, N'Отток', 2, 102202)
	, (3, N'Спящие', 3, 102203)
) as v (K, SEG, ID_SEG, SRC)

drop table if exists #h
select	ID_PROMO = g.N0 + s.K, g.PROMO_NAME, PROMO_NAME_ML = concat(g.N0 + s.K, N'_', g.ML), g.D, g.FD, g.AFTER_TO, s.SEG, s.ID_SEG, g.ID_MECH, s.SRC
into #h
from #g as g cross join #s as s
union all
select 102228, N'Активируй 100р. на чек от 1500р.', N'102228_100р чек 1500р', '2026-12-28', '2026-12-31', '2027-01-04', N'Активные, Новые (низкочастотные)', 4, 14, 102208

if (select count(*) from #h) <> 17
begin
	raiserror(N'102212–102228: в списке шапок не 17 строк — ничего не заведено', 16, 1)
	return
end

if exists (select 1 from I_PROMO as p (nolock) join #h as h on h.ID_PROMO = p.ID_PROMO where p.ID_COMPANY = 1 and p.PROMO_NAME <> h.PROMO_NAME)
begin
	raiserror(N'102212–102228: номер занят другой акцией в I_PROMO — шапки не заведены', 16, 1)
	return
end

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, iif(v.ID_SEG = 4, -6, -52*3), v.D), dateadd(day, -1, v.D), v.D, v.FD, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, v.FD), v.AFTER_TO
	 , N'PUSH', v.SEG, v.ID_SEG, null, (select MECHANICS from I_MECHANICS as m (nolock) where m.ID_MECHANICS = v.ID_MECH), v.ID_MECH, 1, null, null, N'CVM', 1, v.PROMO_NAME_ML
from #h as v
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)

GO


-- ==================================================================================
-- 2. СПИСКИ: КОПИИ МЕСЯЧНЫХ СПИСКОВ СЕГМЕНТОВ (ЦГ И КГ ТЕ ЖЕ); 102228 — НИЗКОЧАСТОТНЫЕ ИЗ 102208
-- ==================================================================================

if cast(getdate() as date) > '2026-12-31'
begin
	raiserror(N'102212–102228: акции прошли — списки не собираются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO between 102212 and 102228) <> 17
begin
	raiserror(N'102212–102228: в I_PROMO не все 17 шапок — списки не собраны', 16, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO_OFFER (nolock) where ID_PROMO in (102201, 102202, 102203, 102208)) <> 4
begin
	raiserror(N'102212–102228: нет одного из списков-источников 102201, 102202, 102203, 102208 — копии не сделаны, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO between 102212 and 102228)
begin
	raiserror(N'102212–102228: списки уже в I_PROMO_OFFER — копии пропущены', 10, 1)
	return
end

declare @msg nvarchar(400)

drop table if exists #src
select	o.ID_PROMO
		, o.ID_CONTACT
		, CONTROL_GROUP = max(o.CONTROL_GROUP)
		, CRM_GUID = max(o.CRM_GUID)
into #src
from I_PROMO_OFFER as o (nolock)
where o.ID_PROMO in (102201, 102202, 102203, 102208) and o.ID_COMPANY = 1
group by o.ID_PROMO, o.ID_CONTACT		-- под NOLOCK строка, которую в этот момент обновляет «MCI List to ML», может прочитаться дважды

create clustered columnstore index cci_src on #src

-- клиент в двух источниках (списки собраны на разных пересчётах I_CVM_CONTACT; замер 30.11 — 0): остаётся в списке своей серии,
-- из копий Активных и Новых убирается — иначе одна неделя дала бы ему две акции, а ошибка здесь была бы вечной (списки уже записаны)
declare @dup bigint = (select count(*) from (select ID_CONTACT from #src group by ID_CONTACT having count(*) > 1) as d)
if @dup > 0
begin
	if exists (select ID_CONTACT from #src where ID_PROMO in (102201, 102202, 102203) group by ID_CONTACT having count(*) > 1)
	begin
		raiserror(N'102212–102228: клиент есть в двух списках серий 102201–102203 — копии не сделаны', 16, 1)
		return
	end
	delete s from #src as s
	where s.ID_PROMO = 102208 and exists (select 1 from #src as z where z.ID_CONTACT = s.ID_CONTACT and z.ID_PROMO in (102201, 102202, 102203))
	set @msg = concat(N'102212–102228: клиентов и в 102208, и в сериях — ', @dup, N'; из копий Активных и Новых убраны')
	raiserror(@msg, 0, 1) with nowait
end

-- низкочастотные Активные и Новые: SEGMENT 1–3, 1–3 визита за 6 недель (как 101426, ч. 1)
drop table if exists #lf
select	ID_CONTACT
into #lf
from I_CVM_CONTACT (nolock)
where ID_COMPANY = 1 and ID_ORGANIZATION = 1
	and ID_CONTACT <> 0
	and SEGMENT in (1, 2, 3)
	and VISITS between 1 and 3
group by ID_CONTACT
option (maxdop 4)

create clustered columnstore index cci_lf on #lf

-- защита от неполного чтения I_CVM_CONTACT: доля низкочастотных в списке 102208 (замер 30.11: 959 668 из 2 860 460 — 33,5 %; порог 30 %)
declare @n208 bigint = (select count(*) from #src where ID_PROMO = 102208)
declare @nlf bigint = (select count(*) from #src as s join #lf as l on l.ID_CONTACT = s.ID_CONTACT where s.ID_PROMO = 102208)
set @msg = concat(N'102228: в списке 102208 клиентов ', @n208, N', из них низкочастотных ', @nlf)
raiserror(@msg, 0, 1) with nowait
if @nlf * 10 < @n208 * 3
begin
	raiserror(N'102228: низкочастотных меньше 30 % списка 102208 (замер 30.11 — 33,5 %; неполное чтение I_CVM_CONTACT?) — списки не собраны, раннер повторит', 16, 1)
	return
end

drop table if exists #map
select	ID_PROMO
		, SRC = case when ID_PROMO = 102228 then 102208
					 else case (ID_PROMO - 102212) % 4 when 0 then 102208 when 1 then 102201 when 2 then 102202 else 102203 end end
		, LF = iif(ID_PROMO = 102228, 1, 0)
into #map
from (values (102212), (102213), (102214), (102215), (102216), (102217), (102218), (102219),
			 (102220), (102221), (102222), (102223), (102224), (102225), (102226), (102227), (102228)) as v (ID_PROMO)

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT m.ID_PROMO, s.ID_CONTACT, s.CONTROL_GROUP, 1, 0, 1, s.CRM_GUID, 1
from #map as m
	join #src as s
	on s.ID_PROMO = m.SRC
where m.LF = 0
	or exists (select 1 from #lf as l where l.ID_CONTACT = s.ID_CONTACT)

select	ID_PROMO
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from I_PROMO_OFFER (nolock)
where ID_PROMO between 102212 and 102228
group by ID_PROMO
order by ID_PROMO
GO
