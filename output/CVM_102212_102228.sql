-- CVM · декабрь 2026 · 3-я и 4-я недели и предновогодняя скидка низкочастотным (решения Елены 30.11.2026).
-- Каждая акция — отдельно по сегментам («акции раздели, чтобы списки были разные и посмотреть эффективность отдельно»), со своей
-- выборкой и КГ («по акциям на пт и вс отдельные выборки каждую неделю»):
--   Активные, Активные LFL и Новые — новая выборка как 102208, КГ 5 % (RN/20 по BUDGET);
--   Случайные / Отток / Спящие — клиенты серий 102201 / 102202 / 102203 без их КГ (сегмент тот же до конца месяца), КГ 10 % (RN/10 по LTV).
--   102212–102215 пт 18.12 «Активируй 20% на конфеты в коробках и шоколад» — механика 4;
--   102216–102219 вс 20.12 «Активируй 20% на икру» — механика 4;
--   102220–102223 пт–вс 25–27.12 «Активируй 20% кешбэка на игристое» — механика 16;
--   102224–102227 вс 27.12 «Активируй 20% на майонез» — механика 4;
--   102228 28–31.12 «Активируй 100р. на чек от 1500р.» — механика 14; часть списка 102208 (ЦГ и КГ): низкочастотные —
--     I_CVM_CONTACT SEGMENT 1–3, VISITS 1–3 за 6 недель (как 101426, ч. 1).
-- LOAD_TO_ML = 0 (акции с выгодой в Manzana Online), LOAD_TO_MC = 1 (PUSH). Период «после»: финиш + 1 … финиш + 4.
--
-- Скрипт для обменника (CVM_API_nightly повторяет до успеха): шапки — только отсутствующие (номер занят другой акцией —
--   ошибка 16, ничего не пишется); нет списков серий 102201–102203 (пишет CVM_102201_102207.sql) или списка 102208
--   (CVM_102208_102211.sql, нужен только 102228) — ошибка 16, раннер повторит; списки уже есть — блок пропускается
--   (16 акций недели пишутся одним INSERT, 102228 — отдельно).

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
-- 2. ОТДЕЛЬНЫЕ ВЫБОРКИ 102212–102227 И КГ
-- ==================================================================================

if cast(getdate() as date) > '2026-12-27'
begin
	raiserror(N'102212–102227: акции прошли — списки не собираются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO in (102212, 102213, 102214, 102215, 102216, 102217, 102218, 102219, 102220, 102221, 102222, 102223, 102224, 102225, 102226, 102227)) <> 16
begin
	raiserror(N'102212–102227: в I_PROMO не все шапки — списки не собраны', 16, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO_OFFER (nolock) where ID_PROMO in (102201, 102202, 102203)) <> 3
begin
	raiserror(N'102212–102227: нет списков серий 102201/102202/102203 — списки не собраны, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102212, 102213, 102214, 102215, 102216, 102217, 102218, 102219, 102220, 102221, 102222, 102223, 102224, 102225, 102226, 102227))
begin
	raiserror(N'102212–102227: списки уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
	return
end

declare @msg nvarchar(400)

-- акция → источник: SRC 0 — новая выборка Активных, Активных LFL и Новых; иначе — клиенты серии без её КГ.
-- PART: 1 — КГ 5 % (RN/20 по BUDGET); 4 Случайные, 5 Отток, 6 Спящие — КГ 10 % (RN/10 по LTV); КГ по каждой акции и части своя
drop table if exists #map
select *
into #map
from (values
	  (102212, 0, 1)
	, (102213, 102201, 4)
	, (102214, 102202, 5)
	, (102215, 102203, 6)
	, (102216, 0, 1)
	, (102217, 102201, 4)
	, (102218, 102202, 5)
	, (102219, 102203, 6)
	, (102220, 0, 1)
	, (102221, 102201, 4)
	, (102222, 102202, 5)
	, (102223, 102203, 6)
	, (102224, 0, 1)
	, (102225, 102201, 4)
	, (102226, 102202, 5)
	, (102227, 102203, 6)
) as v (ID_PROMO, SRC, PART)

-- Активные, Активные LFL и Новые офлайна и омни
drop table if exists #a
select	ID_CONTACT
		, NSEG = count(distinct SEGMENT)
into #a
from I_CVM_CONTACT (nolock)
where ID_COMPANY = 1 and ID_ORGANIZATION = 1
	and ID_CONTACT <> 0
	and SEGMENT in (1, 2, 3)
	and ID_SALE_CHANNEL in (1, 2)
group by ID_CONTACT
option (maxdop 4)

if exists (select 1 from #a where NSEG > 1)
begin
	raiserror(N'102212–102227: у клиента два сегмента в I_CVM_CONTACT (компания 1, орг. 1) — списки не собраны', 16, 1)
	return
end

create clustered columnstore index cci_a on #a

-- защита от неполного чтения (замер 30.11: I_CVM_CONTACT SEGMENT 1–3 — 5 780 060, на пуш — 2 860 460)
declare @n_a bigint = (select count(*) from #a)
if @n_a < 5400000
begin
	set @msg = concat(N'102212–102227: Активных, LFL и Новых ', @n_a, N' — меньше ожидаемого (неполное чтение?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

-- пуш, минус I_GLOBAL_CG, минус I_FRAUD_CONTACT
drop table if exists #an
select	a.ID_CONTACT
		, CRM_GUID = max(b.CRM_GUID)
into #an
from	  #a as a
		inner join I_CONTACT as b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and b.ID_COMPANY = 1
		left join I_GLOBAL_CG as c (nolock)
		on a.ID_CONTACT = c.ID_CONTACT
where b.HAS_PUSH = 1 and b.TOKENS = 1
	and c.ID_CONTACT is null
	and not exists (select 1 from I_FRAUD_CONTACT as f (nolock) where f.ID_CONTACT = a.ID_CONTACT and f.ID_COMPANY = 1)
group by a.ID_CONTACT

create clustered columnstore index cci_an on #an

declare @n_an bigint = (select count(*) from #an)
if @n_an < 2700000
begin
	set @msg = concat(N'102212–102227: Активных, LFL и Новых на пуш ', @n_an, N' — меньше ожидаемого (неполное чтение I_CONTACT?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

-- клиенты серий без их КГ (Елена: сегмент Случайных, Оттока и Спящих один и тот же до конца месяца; КГ серий — без наших акций)
drop table if exists #ser
select	ID_PROMO
		, ID_CONTACT
		, CRM_GUID = max(CRM_GUID)
into #ser
from I_PROMO_OFFER (nolock)
where ID_PROMO in (102201, 102202, 102203) and ID_COMPANY = 1 and CONTROL_GROUP = 0
group by ID_PROMO, ID_CONTACT		-- под NOLOCK строка, которую в этот момент обновляет «MCI List to ML», может прочитаться дважды

create clustered columnstore index cci_ser on #ser

drop table if exists #x
select	m.ID_PROMO, n.ID_CONTACT, CONTROL_GROUP = 0, ID_ORGANIZATION = 1, LOAD_TO_ML = 0, ID_COMPANY = 1, n.CRM_GUID, LOAD_TO_MC = 1, m.PART
into #x
from #map as m
	join #an as n
	on m.SRC = 0
union all
select	m.ID_PROMO, s.ID_CONTACT, 0, 1, 0, 1, s.CRM_GUID, 1, m.PART
from #map as m
	join #ser as s
	on s.ID_PROMO = m.SRC

create clustered columnstore index cci_x on #x

-- клиент в акции один раз (у акций на Отток и Спящих два источника — клиент не может быть в обоих)
if exists (select ID_PROMO, ID_CONTACT from #x group by ID_PROMO, ID_CONTACT having count(*) > 1)
begin
	raiserror(N'102212–102227: клиент попал в акцию дважды — списки не собраны', 16, 1)
	return
end

declare @n_ser bigint = (select count(*) from #ser)
declare @n_x bigint = (select count(*) from #x)
set @msg = concat(N'102212–102227: Активных, LFL и Новых на пуш ', @n_an, N', клиентов серий без КГ ', @n_ser, N', строк списков ', @n_x)
raiserror(@msg, 0, 1) with nowait


drop table if exists #t

select	a.ID_PROMO
		, a.PART
		, a.ID_CONTACT
		, COST_DISCOUNT = round(sum(iif(a.PART = 1, b.BUDGET, b.LTV))/10,0)
		, COST_DISCOUNT1 = sum(iif(a.PART = 1, b.BUDGET, b.LTV))
		, MIN_DATA = min(b.FIRST_DATA)
		, LAST_DATA = max(b.LAST_DATA)
into #t
from	#x as a
	join I_CVM_CONTACT b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and a.ID_COMPANY = b.ID_COMPANY
		and b.ID_ORGANIZATION = 1
where b.ID_CONTACT <> 0
group by a.ID_PROMO, a.PART, a.ID_CONTACT

create clustered columnstore index cci_t on #t

-- защита: I_CVM_CONTACT пересчитали между чтениями — у части строк списка нет строки для подбора КГ
if (select count(*) from #t) <> @n_x
begin
	raiserror(N'102212–102227: не у всех клиентов списков прочитана строка I_CVM_CONTACT — списки не собраны, раннер повторит', 16, 1)
	return
end


-- КГ по каждой акции и части
drop table if exists #cg
create table #cg (ID_PROMO int, ID_CONTACT int)
drop table if exists #best_cg
create table #best_cg (ID_CONTACT int)

declare @p int, @part int, @div int, @error float, @best float, @iter int

drop table if exists #parts
select distinct ID_PROMO, PART into #parts from #t

declare parts cursor local fast_forward for
	select ID_PROMO, PART from #parts
open parts
fetch next from parts into @p, @part

while @@fetch_status = 0
begin
	set @div = iif(@part = 1, 20, 10)
	set @error = 1.0
	set @best = null
	set @iter = 0
	truncate table #best_cg

	drop table if exists #tp
	select ID_CONTACT, COST_DISCOUNT1
			, SEGMENT = ROW_NUMBER() over (order by MIN_DATA, COST_DISCOUNT, LAST_DATA) / @div
	into #tp
	from #t
	where ID_PROMO = @p and PART = @part

	create clustered columnstore index cci_tp on #tp

	while @error >= 0.0005 and @iter < 1000
	begin

	drop table if exists #local_cg

	;with n as (
	select ID_CONTACT
			, R = ROW_NUMBER() over (partition by SEGMENT order by newid())
	from #tp
	)
	select ID_CONTACT
			, CONTROL_GROUP=1
	into #local_cg
	from n
	where R=1

	drop table if exists #stat;
	;with t as (
	select CG = IIF(b.ID_CONTACT is not NULL, 1,0)
			, c.COST_DISCOUNT1
	from	#tp as c
			left join #local_cg as b
			on c.ID_CONTACT=b.ID_CONTACT
	)
	select	CG
			, COST_DISCOUNT= sum(COST_DISCOUNT1)/ count(*)
			, COUNT_CLIENT = count(*)
	into #stat
	from t
	group by CG
	;

	set @error = isnull((select abs(a.COST_DISCOUNT - b.COST_DISCOUNT) / nullif(a.COST_DISCOUNT, 0)
			from #stat a
				join #stat b
					on a.CG = 0
					and b.CG = 1
			), 1.0)

	if @best is null or @error < @best
	begin
		set @best = @error
		truncate table #best_cg
		insert #best_cg (ID_CONTACT) select ID_CONTACT from #local_cg
	end

	set @iter += 1
	end

	set @msg = concat(@p, N' часть ', @part, N': КГ ', (select count(*) from #best_cg), N', попыток ', @iter, N', ошибка ', @best)
	raiserror(@msg, 0, 1) with nowait

	insert into #cg (ID_PROMO, ID_CONTACT)
	select @p, ID_CONTACT from #best_cg

	fetch next from parts into @p, @part
end
close parts
deallocate parts

create clustered columnstore index cci_cg on #cg

UPDATE d
SET CONTROL_GROUP=1
from	#cg as a
		inner join  #x as d
		on a.ID_CONTACT=d.ID_CONTACT
		and a.ID_PROMO=d.ID_PROMO


-- списки записал другой запуск, пока подбиралась КГ
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102212, 102213, 102214, 102215, 102216, 102217, 102218, 102219, 102220, 102221, 102222, 102223, 102224, 102225, 102226, 102227))
begin
	raiserror(N'102212–102227: списки записаны другим запуском — вставка пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC
from #x


select	ID_PROMO
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from #x
group by ID_PROMO
order by ID_PROMO
GO


-- ==================================================================================
-- 3. 102228 «Активируй 100р. на чек от 1500р.» 28–31.12: НИЗКОЧАСТОТНЫЕ ИЗ СПИСКА 102208 (ЦГ И КГ ТЕ ЖЕ)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-31'
begin
	raiserror(N'102228: акция прошла — список не собирается', 10, 1)
	return
end
if not exists (select 1 from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO = 102228)
begin
	raiserror(N'102228: нет шапки в I_PROMO — список не собран', 16, 1)
	return
end
if not exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102208)
begin
	raiserror(N'102228: нет списка 102208 — список не собран, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102228)
begin
	raiserror(N'102228: список уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
	return
end

declare @msg nvarchar(400)

drop table if exists #src
select	ID_CONTACT
		, CONTROL_GROUP = max(CONTROL_GROUP)
		, CRM_GUID = max(CRM_GUID)
into #src
from I_PROMO_OFFER (nolock)
where ID_PROMO = 102208 and ID_COMPANY = 1
group by ID_CONTACT		-- под NOLOCK строка, которую в этот момент обновляет «MCI List to ML», может прочитаться дважды

create clustered columnstore index cci_src on #src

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
declare @n208 bigint = (select count(*) from #src)
declare @nlf bigint = (select count(*) from #src as s join #lf as l on l.ID_CONTACT = s.ID_CONTACT)
set @msg = concat(N'102228: в списке 102208 клиентов ', @n208, N', из них низкочастотных ', @nlf)
raiserror(@msg, 0, 1) with nowait
if @nlf * 10 < @n208 * 3
begin
	raiserror(N'102228: низкочастотных меньше 30 % списка 102208 (замер 30.11 — 33,5 %; неполное чтение I_CVM_CONTACT?) — список не собран, раннер повторит', 16, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT 102228, s.ID_CONTACT, s.CONTROL_GROUP, 1, 0, 1, s.CRM_GUID, 1
from #src as s
where exists (select 1 from #lf as l where l.ID_CONTACT = s.ID_CONTACT)

select	ID_PROMO = 102228
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from I_PROMO_OFFER (nolock)
where ID_PROMO = 102228
GO
