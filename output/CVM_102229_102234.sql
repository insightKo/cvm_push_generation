-- CVM · декабрь 2026 · слипы (решения Елены 30.11.2026), канал SLIP, без пушей:
--   102229–102232 «Купон 50р. на любую покупку» — Активные и Активные LFL без PUSH/APP, каждую неделю ср–вт
--     (02–08, 09–15, 16–22, 23–29.12); выборка каждую неделю новая — здесь только 102229 (старт 02.12), списки 102230–102232
--     собирает агент списков в дату «авто» (за 2 рабочих дня до старта); шапки заводятся сейчас;
--   102233 «Купон 100р. на любую покупку» — Отток без PUSH/APP; 102234 «Купон 200р. на любую покупку» — Спящие без PUSH/APP;
--     выдача 02–24.12, купон 7 дней (до 31.12).
-- Условия — как 101393 (октябрь). Аудитория слипов — клиенты без PUSH/APP (HAS_PUSH <> 1 или TOKENS <> 1), офлайн и омни,
--   минус I_GLOBAL_CG, минус I_FRAUD_CONTACT. КГ: Активные — 5 % (RN/20 по BUDGET), Отток и Спящие — 10 % (RN/10 по LTV).
-- Механика 5 «Купон X р. на покупку», канал SLIP (ID_CHANNEL 4), LOAD_TO_ML = 0, LOAD_TO_MC = 0 (пуша нет).
-- Замер 30.11 (без PUSH/APP, минус ГКГ и фрод): Активные и LFL 2 489 303, Отток 929 497, Спящие 3 101 491.
--
-- Скрипт для обменника (CVM_API_nightly повторяет до успеха): шапки — только отсутствующие (номер занят другой акцией —
--   ошибка 16); списки уже есть хотя бы у одной из трёх — сборка пропускается (пишутся одним INSERT); прочитано меньше ~95 %
--   замера — ошибка 16, раннер повторит.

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
	raiserror(N'102229–102234: акции прошли — шапки не заводятся, файл можно убрать из папки', 10, 1)
	return
end

drop table if exists #h
select *
into #h
from (values
	  (102229, N'Купон 50р. на любую покупку', N'102229_Купон 50р любую покупку', cast('2026-12-02' as date), cast('2026-12-08' as date), cast('2026-12-15' as date), N'Активные', 4)
	, (102230, N'Купон 50р. на любую покупку', N'102230_Купон 50р любую покупку', '2026-12-09', '2026-12-15', '2026-12-22', N'Активные', 4)
	, (102231, N'Купон 50р. на любую покупку', N'102231_Купон 50р любую покупку', '2026-12-16', '2026-12-22', '2026-12-29', N'Активные', 4)
	, (102232, N'Купон 50р. на любую покупку', N'102232_Купон 50р любую покупку', '2026-12-23', '2026-12-29', '2027-01-05', N'Активные', 4)
	, (102233, N'Купон 100р. на любую покупку', N'102233_Купон 100р любую покупку', '2026-12-02', '2026-12-31', '2027-01-04', N'Отток', 2)
	, (102234, N'Купон 200р. на любую покупку', N'102234_Купон 200р любую покупку', '2026-12-02', '2026-12-31', '2027-01-04', N'Спящие', 3)
) as v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML, D, FD, AFTER_TO, SEG, ID_SEG)

if exists (select 1 from I_PROMO as p (nolock) join #h as h on h.ID_PROMO = p.ID_PROMO where p.ID_COMPANY = 1 and p.PROMO_NAME <> h.PROMO_NAME)
begin
	raiserror(N'102229–102234: номер занят другой акцией в I_PROMO — шапки не заведены', 16, 1)
	return
end

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, iif(v.ID_SEG = 4, -6, -52*3), v.D), dateadd(day, -1, v.D), v.D, v.FD, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, v.FD), v.AFTER_TO
	 , N'SLIP', v.SEG, v.ID_SEG, null, (select MECHANICS from I_MECHANICS as m (nolock) where m.ID_MECHANICS = 5), 5, 4, null, null, N'CVM', 1, v.PROMO_NAME_ML
from #h as v
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)

GO


-- ==================================================================================
-- 2. СПИСКИ 102229 (Активные, неделя 02–08.12), 102233 (Отток), 102234 (Спящие) И КГ
-- ==================================================================================

if cast(getdate() as date) > '2026-12-08'
begin
	raiserror(N'102229/102233/102234: старт прошёл больше недели назад — списки не собираются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO in (102229, 102233, 102234)) <> 3
begin
	raiserror(N'102229/102233/102234: в I_PROMO не все шапки — списки не собраны', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102229, 102233, 102234))
begin
	raiserror(N'102229/102233/102234: списки уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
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
	and SEGMENT in (2, 3, 5, 6)
	and ID_SALE_CHANNEL in (1, 2)
group by ID_CONTACT
option (maxdop 4)

if exists (select 1 from #a where NSEG > 1)
begin
	raiserror(N'102229/102233/102234: у клиента два сегмента в I_CVM_CONTACT (компания 1, орг. 1) — списки не собраны', 16, 1)
	return
end

create clustered columnstore index cci_a on #a

-- без PUSH/APP, минус I_GLOBAL_CG, минус I_FRAUD_CONTACT
drop table if exists #x
select	ID_PROMO = case when a.SEGMENT in (2, 3) then 102229 when a.SEGMENT = 5 then 102233 else 102234 end
		, a.ID_CONTACT
		, CONTROL_GROUP = 0
		, ID_ORGANIZATION = 1
		, LOAD_TO_ML = 0
		, ID_COMPANY = 1
		, CRM_GUID = max(b.CRM_GUID)
		, LOAD_TO_MC = 0
		, PART = case when a.SEGMENT in (2, 3) then 1 else a.SEGMENT end
into #x
from	  #a as a
		inner join I_CONTACT as b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and b.ID_COMPANY = 1
		left join I_GLOBAL_CG as c (nolock)
		on a.ID_CONTACT = c.ID_CONTACT
where c.ID_CONTACT is null
	and not exists (select 1 from I_CONTACT as p (nolock) where p.ID_CONTACT = a.ID_CONTACT and p.ID_COMPANY = 1 and p.HAS_PUSH = 1 and p.TOKENS = 1)
	and not exists (select 1 from I_FRAUD_CONTACT as f (nolock) where f.ID_CONTACT = a.ID_CONTACT and f.ID_COMPANY = 1)
group by a.ID_CONTACT, a.SEGMENT

create clustered columnstore index cci_x on #x

-- защита от неполного чтения I_CVM_CONTACT / I_CONTACT (замер 30.11: 2 489 303 / 929 497 / 3 101 491; порог ≈95 %)
declare @x1 bigint = (select count(*) from #x where ID_PROMO = 102229)
declare @x5 bigint = (select count(*) from #x where ID_PROMO = 102233)
declare @x6 bigint = (select count(*) from #x where ID_PROMO = 102234)
if @x1 < 2350000 or @x5 < 880000 or @x6 < 2940000
begin
	set @msg = concat(N'102229/102233/102234: клиентов ', @x1, N' / ', @x5, N' / ', @x6, N' — меньше ожидаемого (неполное чтение?), списки не собраны')
	raiserror(@msg, 16, 1)
	return
end

set @msg = concat(N'102229/102233/102234: строк списков ', @x1, N' / ', @x5, N' / ', @x6)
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

if (select count(*) from #t) <> (select count(*) from #x)
begin
	raiserror(N'102229/102233/102234: не у всех клиентов списков прочитана строка I_CVM_CONTACT — списки не собраны, раннер повторит', 16, 1)
	return
end


-- КГ по каждой акции (часть 1 — 5 %, RN/20 по BUDGET; 5, 6 — 10 %, RN/10 по LTV)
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


UPDATE d
SET CONTROL_GROUP=1
from	#cg as a
		inner join  #x as d
		on a.ID_CONTACT=d.ID_CONTACT
		and a.ID_PROMO=d.ID_PROMO


if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102229, 102233, 102234))
begin
	raiserror(N'102229/102233/102234: списки записаны другим запуском — вставка пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC
from #x


select	ID_PROMO
		, [Клиентов в списке] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from #x
group by ID_PROMO
order by ID_PROMO
GO
