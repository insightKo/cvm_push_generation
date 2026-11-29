-- CVM · декабрь 2026 · «подготовка к Новому году» (решения Елены 30.11.2026):
--   102201 «Дарим 100р. монетами к Новому году» — Случайные (SEGMENT 4);
--   102202 «Дарим 150р. монетами к Новому году» — Отток (SEGMENT 5);
--   102203 «Дарим 200р. монетами к Новому году» — Спящие (SEGMENT 6).
--     Начисление каждый вторник без активации, монеты до воскресенья 23:59: 01–06, 08–13, 15–20, 22–27.12 (_1…_4 в Google).
--     Одна шапка и один список на весь декабрь (как 101426, 101556). Пуши вт и пт.
--   102204 / 102205 / 102206 «Активируй 300р. на чек от 1500р.» — Случайные / Отток / Спящие, 28–31.12, пуши 28 и 30.12.
--     Список — копия списка серии своего сегмента вместе с КГ (Елена: «сегмент … один и тот же до конца месяца»).
--   102207 «Баланс баллов» — вся база (SEGMENT 1–6), пуш 31.12 утром; КГ серий 102201–102203 в список не входят
--     (они до конца месяца без наших сообщений).
-- Сборка: I_CVM_CONTACT организация 1; серии — офлайн и омни (ID_SALE_CHANNEL 1, 2), баланс — все каналы;
--   + I_CONTACT (HAS_PUSH = 1, TOKENS = 1), минус I_GLOBAL_CG, минус I_FRAUD_CONTACT.
--   КГ: SEGMENT 4–6 — 10 % (RN/10 по LTV), SEGMENT 1–3 — 5 % (RN/20 по BUDGET); подбор, пока средние ЦГ и КГ
--   не разойдутся меньше чем на 0,05 % (не больше 1 000 попыток, берётся лучшая).
-- Механики: 15 «Начисление монет» (серии), 14 «Скидка X р. на чек» (28–31.12), 7 «Коммуникация» (баланс).
--   LOAD_TO_ML = 0 у акций с выгодой, 2 у коммуникации; LOAD_TO_MC = 1.
-- Период «после»: финиш + 1 … финиш + 4 (монеты серий сгорают в воскресенье 27.12 — раньше финиша + 4).
-- Замер 30.11 (I_CVM_CONTACT, орг. 1, все каналы): SEGMENT 4 — 2 126 077, 5 — 1 857 443, 6 — 3 931 501, 1–6 — 13 695 081.
--
-- Скрипт для обменника (CVM_API_nightly повторяет до успеха): шапки — только отсутствующие (номер занят другой акцией —
--   ошибка 16, ничего не пишется); список уже есть — блок пропускается; прочитано меньше ожидаемого — ошибка 16, раннер повторит.

SET QUOTED_IDENTIFIER ON
SET ANSI_NULLS ON
SET ANSI_WARNINGS ON
SET ARITHABORT ON
SET NOCOUNT ON
SET XACT_ABORT ON		-- любая ошибка выполнения обрывает пакет: после сбоя до INSERT в I_PROMO_OFFER дело не дойдёт
GO

USE mci_model
GO


-- ==================================================================================
-- 1. ШАПКИ В I_PROMO (заводятся только отсутствующие)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-31'
begin
	raiserror(N'102201–102207: акции прошли — шапки не заводятся, файл можно убрать из папки', 10, 1)
	return
end

drop table if exists #h
select *
into #h
from (values
	  (102201, N'Дарим 100р. монетами к Новому году', N'102201_Дарим 100р монетами Новому году', cast('2026-12-01' as date), cast('2026-12-27' as date), cast('2026-12-31' as date), N'Случайные', 12, 15)
	, (102202, N'Дарим 150р. монетами к Новому году', N'102202_Дарим 150р монетами Новому году', '2026-12-01', '2026-12-27', '2026-12-31', N'Отток', 2, 15)
	, (102203, N'Дарим 200р. монетами к Новому году', N'102203_Дарим 200р монетами Новому году', '2026-12-01', '2026-12-27', '2026-12-31', N'Спящие', 3, 15)
	, (102204, N'Активируй 300р. на чек от 1500р.', N'102204_300р чек 1500р', '2026-12-28', '2026-12-31', '2027-01-04', N'Случайные', 12, 14)
	, (102205, N'Активируй 300р. на чек от 1500р.', N'102205_300р чек 1500р', '2026-12-28', '2026-12-31', '2027-01-04', N'Отток', 2, 14)
	, (102206, N'Активируй 300р. на чек от 1500р.', N'102206_300р чек 1500р', '2026-12-28', '2026-12-31', '2027-01-04', N'Спящие', 3, 14)
	, (102207, N'Баланс баллов', N'102207_Баланс баллов', '2026-12-31', '2026-12-31', '2027-01-04', N'Вся база', 28, 7)
) as v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML, D, FD, AFTER_TO, SEG, ID_SEG, ID_MECH)

-- номер уже занят другой акцией (другое название) — ничего не заводим
if exists (select 1 from I_PROMO as p (nolock) join #h as h on h.ID_PROMO = p.ID_PROMO where p.ID_COMPANY = 1 and p.PROMO_NAME <> h.PROMO_NAME)
begin
	raiserror(N'102201–102207: номер занят другой акцией в I_PROMO — шапки не заведены', 16, 1)
	return
end

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, -52*3, v.D), dateadd(day, -1, v.D), v.D, v.FD, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, v.FD), v.AFTER_TO
	 , N'PUSH', v.SEG, v.ID_SEG, null, (select MECHANICS from I_MECHANICS as m (nolock) where m.ID_MECHANICS = v.ID_MECH), v.ID_MECH, 1, null, null, N'CVM', 1, v.PROMO_NAME_ML
from #h as v
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)

GO


-- ==================================================================================
-- 2. СЕРИИ 102201–102203: СПИСКИ И КГ 10 %
-- ==================================================================================

if cast(getdate() as date) > '2026-12-27'
begin
	raiserror(N'102201–102203: серии прошли — списки не собираются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO between 102201 and 102207) <> 7
begin
	raiserror(N'102201–102207: в I_PROMO не все 7 шапок — списки не собраны', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102201, 102202, 102203))
begin
	raiserror(N'102201–102203: списки уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
	return
end

declare @msg nvarchar(400)

-- Случайные, Отток, Спящие офлайна и омни
drop table if exists #a
select	ID_CONTACT
		, SEGMENT = max(SEGMENT)
		, NSEG = count(distinct SEGMENT)
		, ID_PROMO = case max(SEGMENT) when 4 then 102201 when 5 then 102202 when 6 then 102203 end
into #a
from I_CVM_CONTACT (nolock)
where ID_COMPANY = 1 and ID_ORGANIZATION = 1
	and ID_CONTACT <> 0
	and SEGMENT in (4, 5, 6)
	and ID_SALE_CHANNEL in (1, 2)
group by ID_CONTACT
option (maxdop 4)

if exists (select 1 from #a where NSEG > 1)
begin
	raiserror(N'102201–102203: у клиента два сегмента в I_CVM_CONTACT (компания 1, орг. 1) — списки не собраны', 16, 1)
	return
end

create clustered columnstore index cci_a on #a

-- защита от неполного чтения I_CVM_CONTACT (замер 30.11 по всем каналам: 2,13 / 1,86 / 3,93 млн)
declare @n4 bigint = (select count(*) from #a where SEGMENT = 4)
declare @n5 bigint = (select count(*) from #a where SEGMENT = 5)
declare @n6 bigint = (select count(*) from #a where SEGMENT = 6)
if @n4 < 2000000 or @n5 < 1750000 or @n6 < 3700000
begin
	set @msg = concat(N'102201–102203: Случайных ', @n4, N', Оттока ', @n5, N', Спящих ', @n6, N' — меньше ожидаемого (неполное чтение?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

-- список: пуш, минус I_GLOBAL_CG, минус I_FRAUD_CONTACT
drop table if exists #x

select	a.ID_PROMO
		, a.ID_CONTACT
		, CONTROL_GROUP = 0
		, ID_ORGANIZATION = 1
		, LOAD_TO_ML = 0
		, ID_COMPANY = 1
		, CRM_GUID = max(b.CRM_GUID)
		, LOAD_TO_MC = 1
		, PART = 4
into #x
from	  #a as a
		inner join I_CONTACT as b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and b.ID_COMPANY = 1
		left join I_GLOBAL_CG as c (nolock)
		on a.ID_CONTACT = c.ID_CONTACT
where b.HAS_PUSH = 1 and b.TOKENS = 1
	and c.ID_CONTACT is null
	and not exists (select 1 from I_FRAUD_CONTACT as f (nolock) where f.ID_CONTACT = a.ID_CONTACT and f.ID_COMPANY = 1)
group by a.ID_PROMO, a.ID_CONTACT

create clustered columnstore index cci_x on #x

-- защита от неполного чтения I_CONTACT (замер 30.11 на пуш без ГКГ и фрода: 903 925 / 873 306 / 714 273)
declare @x4 bigint = (select count(*) from #x where ID_PROMO = 102201)
declare @x5 bigint = (select count(*) from #x where ID_PROMO = 102202)
declare @x6 bigint = (select count(*) from #x where ID_PROMO = 102203)
if @x4 < 850000 or @x5 < 820000 or @x6 < 670000
begin
	set @msg = concat(N'102201–102203: на пуш ', @x4, N' / ', @x5, N' / ', @x6, N' — меньше ожидаемого (неполное чтение I_CONTACT?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

set @msg = concat(N'Клиентов аудиторий ', @n4 + @n5 + @n6, N', строк списков ', (select count(*) from #x))
raiserror(@msg, 0, 1) with nowait


drop table if exists #t

select	a.ID_PROMO
		, a.PART
		, a.ID_CONTACT
		, COST_DISCOUNT = round(sum(b.LTV)/10,0)
		, COST_DISCOUNT1 = sum(b.LTV)
		, MIN_DATA = min(FIRST_DATA)
		, LAST_DATA = max(LAST_DATA)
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
if (select count(*) from #t) <> (select count(*) from #x)
begin
	raiserror(N'102201–102203: не у всех клиентов списков прочитана строка I_CVM_CONTACT — списки не собраны, раннер повторит', 16, 1)
	return
end


-- КГ 10 % по каждой серии (RN/10 по LTV)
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
	set @div = iif(@part = 4, 10, 20)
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


UPDATE d
SET CONTROL_GROUP=1
from	#cg as a
		inner join  #x as d
		on a.ID_CONTACT=d.ID_CONTACT
		and a.ID_PROMO=d.ID_PROMO


-- списки записал другой запуск, пока подбиралась КГ
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102201, 102202, 102203))
begin
	raiserror(N'102201–102203: списки записаны другим запуском — вставка пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC
from #x


-- сводка — только в запуске, который записал списки
select	p.ID_PROMO
		, [Название списка] = p.PROMO_NAME_ML
		, [Клиентов на отправку] = sum(iif(x.CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(x.CONTROL_GROUP = 1, 1, 0))
		, [Дата старта] = p.START_DATE
		, [Загрузка в Манзана Онлайн] = N'да'
from #x as x
		inner join I_PROMO as p (nolock)
		on p.ID_PROMO = x.ID_PROMO
		and p.ID_COMPANY = 1
group by p.ID_PROMO, p.PROMO_NAME_ML, p.START_DATE
order by p.ID_PROMO
GO


-- ==================================================================================
-- 3. 102204–102206 «Активируй 300р. на чек от 1500р.»: КОПИЯ СПИСКОВ СЕРИЙ (ЦГ И КГ ТЕ ЖЕ)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-31'
begin
	raiserror(N'102204–102206: акции прошли — списки не собираются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO_OFFER (nolock) where ID_PROMO in (102201, 102202, 102203)) <> 3
begin
	raiserror(N'102204–102206: нет списков серий 102201–102203 — копия не сделана, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102204, 102205, 102206))
begin
	raiserror(N'102204–102206: списки уже в I_PROMO_OFFER — копия пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT ID_PROMO + 3, ID_CONTACT, max(CONTROL_GROUP), 1, 0, 1, max(CRM_GUID), 1
from I_PROMO_OFFER (nolock)
where ID_PROMO in (102201, 102202, 102203) and ID_COMPANY = 1
group by ID_PROMO, ID_CONTACT		-- под NOLOCK строка, которую в этот момент обновляет «MCI List to ML», может прочитаться дважды

select	ID_PROMO
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from I_PROMO_OFFER (nolock)
where ID_PROMO in (102204, 102205, 102206)
group by ID_PROMO
order by ID_PROMO
GO


-- ==================================================================================
-- 4. 102207 «Баланс баллов» 31.12: ВСЯ БАЗА, КРОМЕ КГ СЕРИЙ; КГ 5 % / 10 %
-- ==================================================================================

if cast(getdate() as date) > '2026-12-30'
begin
	raiserror(N'102207: дата прошла — список не собирается', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO_OFFER (nolock) where ID_PROMO in (102201, 102202, 102203)) <> 3
begin
	raiserror(N'102207: нет списков серий 102201–102203 (их КГ исключаются) — список не собран, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102207)
begin
	raiserror(N'102207: список уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
	return
end

declare @msg nvarchar(400)

drop table if exists #a
select	ID_CONTACT
		, SEGMENT = max(SEGMENT)
		, NSEG = count(distinct SEGMENT)
into #a
from I_CVM_CONTACT (nolock)
where ID_COMPANY = 1 and ID_ORGANIZATION = 1
	and ID_CONTACT <> 0
	and SEGMENT between 1 and 6
group by ID_CONTACT
option (maxdop 4)

if exists (select 1 from #a where NSEG > 1)
begin
	raiserror(N'102207: у клиента два сегмента в I_CVM_CONTACT (компания 1, орг. 1) — список не собран', 16, 1)
	return
end

create clustered columnstore index cci_a on #a

declare @n_a bigint = (select count(*) from #a)
if @n_a < 13000000
begin
	set @msg = concat(N'102207: клиентов базы ', @n_a, N' — меньше 13 млн (неполное чтение?), список не собран')
	raiserror(@msg, 16, 1)
	return
end

-- КГ серий — без наших сообщений до конца месяца
drop table if exists #ex
select ID_CONTACT
into #ex
from I_PROMO_OFFER (nolock)
where ID_PROMO in (102201, 102202, 102203) and CONTROL_GROUP = 1
group by ID_CONTACT

drop table if exists #x

select	ID_PROMO = 102207
		, a.ID_CONTACT
		, CONTROL_GROUP = 0
		, ID_ORGANIZATION = 1
		, LOAD_TO_ML = 2
		, ID_COMPANY = 1
		, CRM_GUID = max(b.CRM_GUID)
		, LOAD_TO_MC = 1
		, PART = iif(a.SEGMENT >= 4, 4, 1)
into #x
from	  #a as a
		inner join I_CONTACT as b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and b.ID_COMPANY = 1
		left join I_GLOBAL_CG as c (nolock)
		on a.ID_CONTACT = c.ID_CONTACT
		left join #ex as e
		on a.ID_CONTACT = e.ID_CONTACT
where b.HAS_PUSH = 1 and b.TOKENS = 1
	and c.ID_CONTACT is null
	and e.ID_CONTACT is null
	and not exists (select 1 from I_FRAUD_CONTACT as f (nolock) where f.ID_CONTACT = a.ID_CONTACT and f.ID_COMPANY = 1)
group by a.ID_CONTACT, a.SEGMENT

create clustered columnstore index cci_x on #x

-- защита от неполного чтения I_CONTACT (замер 30.11 на пуш без ГКГ и фрода: SEGMENT 1–3 — 2 860 460, 4–6 — ≈2,24 млн без КГ серий)
declare @x1 bigint = (select count(*) from #x where PART = 1)
declare @x4 bigint = (select count(*) from #x where PART = 4)
if @x1 < 2700000 or @x4 < 2100000
begin
	set @msg = concat(N'102207: на пуш ', @x1, N' / ', @x4, N' — меньше ожидаемого (неполное чтение I_CONTACT?), список не собран')
	raiserror(@msg, 16, 1)
	return
end

set @msg = concat(N'102207: клиентов базы ', @n_a, N', строк списка ', (select count(*) from #x))
raiserror(@msg, 0, 1) with nowait


drop table if exists #t

select	a.ID_PROMO
		, a.PART
		, a.ID_CONTACT
		, COST_DISCOUNT = round(sum(iif(a.PART = 4, b.LTV, b.BUDGET))/10,0)
		, COST_DISCOUNT1 = sum(iif(a.PART = 4, b.LTV, b.BUDGET))
		, MIN_DATA = min(FIRST_DATA)
		, LAST_DATA = max(LAST_DATA)
into #t
from	#x as a
	join I_CVM_CONTACT b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and a.ID_COMPANY = b.ID_COMPANY
		and b.ID_ORGANIZATION = 1
where b.ID_CONTACT <> 0
group by a.ID_PROMO, a.PART, a.ID_CONTACT

create clustered columnstore index cci_t on #t

if (select count(*) from #t) <> (select count(*) from #x)
begin
	raiserror(N'102207: не у всех клиентов списка прочитана строка I_CVM_CONTACT — список не собран, раннер повторит', 16, 1)
	return
end


-- КГ: часть 1 (SEGMENT 1–3) — 5 %, RN/20 по BUDGET; часть 4 (SEGMENT 4–6) — 10 %, RN/10 по LTV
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
	set @div = iif(@part = 4, 10, 20)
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


UPDATE d
SET CONTROL_GROUP=1
from	#cg as a
		inner join  #x as d
		on a.ID_CONTACT=d.ID_CONTACT
		and a.ID_PROMO=d.ID_PROMO


if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102207)
begin
	raiserror(N'102207: список записан другим запуском — вставка пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC
from #x


select	[ID_PROMO] = 102207
		, [Часть] = iif(x.PART = 4, N'Случайные, Отток, Спящие', N'Новые, Активные, Активные LFL')
		, [Клиентов на отправку] = sum(iif(x.CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(x.CONTROL_GROUP = 1, 1, 0))
from #x as x
group by x.PART
order by x.PART
GO
