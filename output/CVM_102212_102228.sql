-- CVM · декабрь 2026 · 3-я и 4-я недели и предновогодняя скидка Активным и Новым (решения Елены 30.11.2026).
-- Каждая акция — отдельно по сегментам («акции раздели, чтобы списки были разные и посмотреть эффективность отдельно»):
--   Активные, Активные LFL и Новые (+0) · Случайные (+1) · Отток (+2) · Спящие (+3):
--   102212–102215 пт 18.12 «Активируй 20% на конфеты в коробках и шоколад» — механика 4;
--   102216–102219 вс 20.12 «Активируй 20% на икру» — механика 4;
--   102220–102223 пт–вс 25–27.12 «Активируй 20% кешбэка на игристое» — механика 16;
--   102224–102227 вс 27.12 «Активируй 20% на майонез» — механика 4;
--   102228 28–31.12 «Активируй 100р. на чек от 1500р.» — все Активные, Активные LFL и Новые (Елена: «все активные и новые») — механика 14.
-- Период «после»: финиш + 1 … финиш + 4.
-- Списки — у каждой акции своя новая выборка и своя КГ (Елена 30.11: «по акциям на пт и вс отдельные выборки каждую неделю»,
--   «серия там не действует для оттока и спящих — просто выбирай заново»): клиенты своего сегмента I_CVM_CONTACT, офлайн и омни
--   (ID_SALE_CHANNEL 1, 2), + I_CONTACT (HAS_PUSH = 1, TOKENS = 1), минус I_GLOBAL_CG, минус I_FRAUD_CONTACT.
--   КГ: Активные, Активные LFL и Новые (SEGMENT 1–3) — 5 % (RN/20 по BUDGET); Случайные (4), Отток (5), Спящие (6) — 10 % (RN/10 по LTV);
--   подбор, пока средние ЦГ и КГ не разойдутся меньше чем на 0,05 % (до 1 000 попыток, берётся лучшая).
-- LOAD_TO_ML = 0 (акции с выгодой в Manzana Online), LOAD_TO_MC = 1 (PUSH).
-- Замер 30.11 на пуш без ГКГ и фрода: SEGMENT 1–3 — 2 860 460, 4 — 903 925, 5 — 873 306, 6 — 714 273.
--
-- Скрипт для обменника (CVM_API_nightly повторяет до успеха): шапки — только отсутствующие (номер занят другой акцией —
--   ошибка 16, ничего не пишется); списки уже есть хотя бы у одной акции файла — сборка пропускается (пишутся одним INSERT);
--   прочитано меньше ~95 % замера — ошибка 16, раннер повторит. От других списков не зависит.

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
select 102228, N'Активируй 100р. на чек от 1500р.', N'102228_100р чек 1500р', '2026-12-28', '2026-12-31', '2027-01-04', N'Активные, Новые', 4, 14, 102208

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
-- 2. НОВЫЕ ВЫБОРКИ И КГ ПО КАЖДОЙ АКЦИИ
-- ==================================================================================

if cast(getdate() as date) > '2026-12-27'
begin
	raiserror(N'102212–102228: акции прошли — списки не собираются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO in (102212, 102213, 102214, 102215, 102216, 102217, 102218, 102219, 102220, 102221, 102222, 102223, 102224, 102225, 102226, 102227, 102228)) <> 17
begin
	raiserror(N'102212–102228: в I_PROMO не все шапки — списки не собраны', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102212, 102213, 102214, 102215, 102216, 102217, 102218, 102219, 102220, 102221, 102222, 102223, 102224, 102225, 102226, 102227, 102228))
begin
	raiserror(N'102212–102228: списки уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
	return
end

declare @msg nvarchar(400)

-- акция → сегмент: SRC 0 — Активные, Активные LFL и Новые (SEGMENT 1–3); 4 — Случайные, 5 — Отток, 6 — Спящие.
-- У каждой акции своя новая выборка (Елена: «по акциям на пт и вс отдельные выборки каждую неделю», «серия там не действует,
-- выбирай заново»). PART: 1 — КГ 5 % (RN/20 по BUDGET); 4, 5, 6 — КГ 10 % (RN/10 по LTV); КГ по каждой акции и части своя
drop table if exists #map
select *
into #map
from (values
	  (102212, 0, 1)
	, (102213, 4, 4)
	, (102214, 5, 5)
	, (102215, 6, 6)
	, (102216, 0, 1)
	, (102217, 4, 4)
	, (102218, 5, 5)
	, (102219, 6, 6)
	, (102220, 0, 1)
	, (102221, 4, 4)
	, (102222, 5, 5)
	, (102223, 6, 6)
	, (102224, 0, 1)
	, (102225, 4, 4)
	, (102226, 5, 5)
	, (102227, 6, 6)
	, (102228, 0, 1)
) as v (ID_PROMO, SRC, PART)

-- клиенты SEGMENT 1–6 офлайна и омни
drop table if exists #a
select	ID_CONTACT
		, SEG = max(SEGMENT)
		, NSEG = count(distinct SEGMENT)
into #a
from I_CVM_CONTACT (nolock)
where ID_COMPANY = 1 and ID_ORGANIZATION = 1
	and ID_CONTACT <> 0
	and SEGMENT between 1 and 6
	and ID_SALE_CHANNEL in (1, 2)
group by ID_CONTACT
option (maxdop 4)

if exists (select 1 from #a where NSEG > 1)
begin
	raiserror(N'102212–102228: у клиента два сегмента в I_CVM_CONTACT (компания 1, орг. 1) — списки не собраны', 16, 1)
	return
end

create clustered columnstore index cci_a on #a

-- защита от неполного чтения I_CVM_CONTACT (замер 30.11: SEGMENT 1–3 — 5 780 060, 4 — 2 126 077, 5 — 1 857 443, 6 — 3 931 501)
declare @n13 bigint = (select count(*) from #a where SEG <= 3)
declare @n4 bigint = (select count(*) from #a where SEG = 4)
declare @n5 bigint = (select count(*) from #a where SEG = 5)
declare @n6 bigint = (select count(*) from #a where SEG = 6)
if @n13 < 5400000 or @n4 < 2000000 or @n5 < 1750000 or @n6 < 3700000
begin
	set @msg = concat(N'102212–102228: клиентов SEGMENT 1–3 / 4 / 5 / 6 — ', @n13, N' / ', @n4, N' / ', @n5, N' / ', @n6, N' — меньше ожидаемого (неполное чтение?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

-- пуш, минус I_GLOBAL_CG, минус I_FRAUD_CONTACT
drop table if exists #an
select	a.ID_CONTACT
		, a.SEG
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
group by a.ID_CONTACT, a.SEG

create clustered columnstore index cci_an on #an

-- защита от неполного чтения I_CONTACT (замер 30.11 на пуш без ГКГ и фрода: SEGMENT 1–3 — 2 860 460, 4 — 903 925, 5 — 873 306, 6 — 714 273)
declare @p13 bigint = (select count(*) from #an where SEG <= 3)
declare @p4 bigint = (select count(*) from #an where SEG = 4)
declare @p5 bigint = (select count(*) from #an where SEG = 5)
declare @p6 bigint = (select count(*) from #an where SEG = 6)
if @p13 < 2700000 or @p4 < 850000 or @p5 < 820000 or @p6 < 670000
begin
	set @msg = concat(N'102212–102228: на пуш SEGMENT 1–3 / 4 / 5 / 6 — ', @p13, N' / ', @p4, N' / ', @p5, N' / ', @p6, N' — меньше ожидаемого (неполное чтение I_CONTACT?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

drop table if exists #x
select	m.ID_PROMO, n.ID_CONTACT, CONTROL_GROUP = 0, ID_ORGANIZATION = 1, LOAD_TO_ML = 0, ID_COMPANY = 1, n.CRM_GUID, LOAD_TO_MC = 1, m.PART
into #x
from #map as m
	join #an as n
	on m.SRC = 0 and n.SEG <= 3
union all
select	m.ID_PROMO, n.ID_CONTACT, 0, 1, 0, 1, n.CRM_GUID, 1, m.PART
from #map as m
	join #an as n
	on m.SRC > 0 and n.SEG = m.SRC

create clustered columnstore index cci_x on #x

-- клиент в акции один раз
if exists (select ID_PROMO, ID_CONTACT from #x group by ID_PROMO, ID_CONTACT having count(*) > 1)
begin
	raiserror(N'102212–102228: клиент попал в акцию дважды — списки не собраны', 16, 1)
	return
end

declare @n_x bigint = (select count(*) from #x)
set @msg = concat(N'102212–102228: на пуш SEGMENT 1–3 / 4 / 5 / 6 — ', @p13, N' / ', @p4, N' / ', @p5, N' / ', @p6, N', строк списков ', @n_x)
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
	raiserror(N'102212–102228: не у всех клиентов списков прочитана строка I_CVM_CONTACT — списки не собраны, раннер повторит', 16, 1)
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
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102212, 102213, 102214, 102215, 102216, 102217, 102218, 102219, 102220, 102221, 102222, 102223, 102224, 102225, 102226, 102227, 102228))
begin
	raiserror(N'102212–102228: списки записаны другим запуском — вставка пропущена', 10, 1)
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
