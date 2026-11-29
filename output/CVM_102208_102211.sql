-- CVM · декабрь 2026 · алкогольные акции 1-й и 2-й недели (решения Елены 30.11.2026):
--   102208 «Активируй 30% кешбэка на игристое» — Активные, Активные LFL и Новые (SEGMENT 1–3), пт–вс 04–06.12;
--   102209 «Активируй 50% кешбэка на игристое» — Отток и Спящие, 04–06.12;
--   102210 «Вернём 200р. монетами с покупки крепких напитков» — Активные, Активные LFL и Новые, пт–вс 11–13.12;
--   102211 «Активируй 30% кешбэка на крепкие напитки» — Отток и Спящие, 11–13.12.
-- Списки:
--   102208 — офлайн и омни (ID_SALE_CHANNEL 1, 2), + I_CONTACT (HAS_PUSH = 1, TOKENS = 1), минус I_GLOBAL_CG, минус I_FRAUD_CONTACT;
--     КГ 5 % (RN/20 по BUDGET), подбор, пока средние ЦГ и КГ не разойдутся меньше чем на 0,05 % (до 1 000 попыток, берётся лучшая);
--   102210 — копия списка 102208 вместе с КГ (та же аудитория обе недели; блок 4, ждёт только 102208);
--   102209 и 102211 — копия списков серий 102202 (Отток) и 102203 (Спящие) вместе с КГ (Елена: «сегмент для случайных, отток
--     и спящих один и тот же до конца месяца»).
-- Механики: 16 «Кешбэк X% с покупки категории» (102208, 102209, 102211), 8 «Кешбэк X р. с покупки категории» (102210).
--   LOAD_TO_ML = 0 (акции с выгодой в Manzana Online), LOAD_TO_MC = 1 (PUSH). Период «после»: финиш + 1 … сгорание монет
--   (следующее воскресенье: 13.12 и 20.12).
-- Замер 30.11 (sql-senior): SEGMENT 1–3 на пуш без ГКГ и фрода — 2 860 460; I_CVM_CONTACT SEGMENT 1–3 — 5 780 060.
--
-- Скрипт для обменника (CVM_API_nightly повторяет до успеха): шапки — только отсутствующие (номер занят другой акцией —
--   ошибка 16, ничего не пишется); список уже есть — блок пропускается; прочитано меньше ~95 % замера — ошибка 16, раннер
--   повторит; нет списков серий 102202/102203 — ошибка 16, раннер повторит (их пишет CVM_102201_102207.sql).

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

if cast(getdate() as date) > '2026-12-13'
begin
	raiserror(N'102208–102211: акции прошли — шапки не заводятся, файл можно убрать из папки', 10, 1)
	return
end

drop table if exists #h
select *
into #h
from (values
	  (102208, N'Активируй 30% кешбэка на игристое', N'102208_30 кешбэка игристое', cast('2026-12-04' as date), cast('2026-12-06' as date), cast('2026-12-13' as date), N'Активные, Новые', 4, 16)
	, (102209, N'Активируй 50% кешбэка на игристое', N'102209_50 кешбэка игристое', '2026-12-04', '2026-12-06', '2026-12-13', N'Отток, Спящие', 2, 16)
	, (102210, N'Вернём 200р. монетами с покупки крепких напитков', N'102210_200 монет крепких напитков', '2026-12-11', '2026-12-13', '2026-12-20', N'Активные, Новые', 4, 8)
	, (102211, N'Активируй 30% кешбэка на крепкие напитки', N'102211_30 кешбэка крепкие напитки', '2026-12-11', '2026-12-13', '2026-12-20', N'Отток, Спящие', 2, 16)
) as v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML, D, FD, AFTER_TO, SEG, ID_SEG, ID_MECH)

if exists (select 1 from I_PROMO as p (nolock) join #h as h on h.ID_PROMO = p.ID_PROMO where p.ID_COMPANY = 1 and p.PROMO_NAME <> h.PROMO_NAME)
begin
	raiserror(N'102208–102211: номер занят другой акцией в I_PROMO — шапки не заведены', 16, 1)
	return
end

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, iif(v.ID_SEG = 4, -6, -52*3), v.D), dateadd(day, -1, v.D), v.D, v.FD, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, v.FD), v.AFTER_TO
	 , N'PUSH', v.SEG, v.ID_SEG, null, (select MECHANICS from I_MECHANICS as m (nolock) where m.ID_MECHANICS = v.ID_MECH), v.ID_MECH, 1, null, null, N'CVM', 1, v.PROMO_NAME_ML
from #h as v
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)

GO


-- ==================================================================================
-- 2. 102208: АКТИВНЫЕ, АКТИВНЫЕ LFL И НОВЫЕ — СПИСОК И КГ 5 %
-- ==================================================================================

if cast(getdate() as date) > '2026-12-06'
begin
	raiserror(N'102208: акция прошла — список не собирается', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO between 102208 and 102211) <> 4
begin
	raiserror(N'102208–102211: в I_PROMO не все 4 шапки — списки не собраны', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102208)
begin
	raiserror(N'102208: список уже в I_PROMO_OFFER — сборка пропущена', 10, 1)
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
	and SEGMENT in (1, 2, 3)
	and ID_SALE_CHANNEL in (1, 2)
group by ID_CONTACT
option (maxdop 4)

if exists (select 1 from #a where NSEG > 1)
begin
	raiserror(N'102208: у клиента два сегмента в I_CVM_CONTACT (компания 1, орг. 1) — список не собран', 16, 1)
	return
end

create clustered columnstore index cci_a on #a

declare @n_a bigint = (select count(*) from #a)
if @n_a < 5400000
begin
	set @msg = concat(N'102208: Активных, LFL и Новых ', @n_a, N' — меньше ожидаемого (неполное чтение?), список не собран')
	raiserror(@msg, 16, 1)
	return
end

drop table if exists #x

select	ID_PROMO = 102208
		, a.ID_CONTACT
		, CONTROL_GROUP = 0
		, ID_ORGANIZATION = 1
		, LOAD_TO_ML = 0
		, ID_COMPANY = 1
		, CRM_GUID = max(b.CRM_GUID)
		, LOAD_TO_MC = 1
		, PART = 1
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
group by a.ID_CONTACT

create clustered columnstore index cci_x on #x

declare @x1 bigint = (select count(*) from #x)
if @x1 < 2700000
begin
	set @msg = concat(N'102208: на пуш ', @x1, N' — меньше ожидаемого (неполное чтение I_CONTACT?), список не собран')
	raiserror(@msg, 16, 1)
	return
end

set @msg = concat(N'102208: клиентов ', @n_a, N', строк списка ', @x1)
raiserror(@msg, 0, 1) with nowait


drop table if exists #t

select	a.ID_PROMO
		, a.PART
		, a.ID_CONTACT
		, COST_DISCOUNT = round(sum(b.BUDGET)/10,0)
		, COST_DISCOUNT1 = sum(b.BUDGET)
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
	raiserror(N'102208: не у всех клиентов списка прочитана строка I_CVM_CONTACT — список не собран, раннер повторит', 16, 1)
	return
end


-- КГ 5 % (RN/20 по BUDGET)
drop table if exists #best_cg
create table #best_cg (ID_CONTACT int)

declare @error float = 1.0, @best float = null, @iter int = 0

drop table if exists #tp
select ID_CONTACT, COST_DISCOUNT1
		, SEGMENT = ROW_NUMBER() over (order by MIN_DATA, COST_DISCOUNT, LAST_DATA) / 20
into #tp
from #t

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

set @msg = concat(N'102208: КГ ', (select count(*) from #best_cg), N', попыток ', @iter, N', ошибка ', @best)
raiserror(@msg, 0, 1) with nowait

UPDATE d
SET CONTROL_GROUP=1
from	#best_cg as a
		inner join  #x as d
		on a.ID_CONTACT=d.ID_CONTACT


if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102208)
begin
	raiserror(N'102208: список записан другим запуском — вставка пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC
from #x

select	ID_PROMO = 102208
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from #x
GO


-- ==================================================================================
-- 3. КОПИИ 102209 И 102211 ← 102202 + 102203 (ЦГ и КГ те же)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-13'
begin
	raiserror(N'102209/102211: акции прошли — копии не делаются', 10, 1)
	return
end
if (select count(distinct ID_PROMO) from I_PROMO_OFFER (nolock) where ID_PROMO in (102202, 102203)) <> 2
begin
	raiserror(N'102209/102211: нет списков серий 102202/102203 — копии не сделаны, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO in (102209, 102211))
begin
	raiserror(N'102209/102211: списки уже в I_PROMO_OFFER — копии пропущены', 10, 1)
	return
end

drop table if exists #src
select	o.ID_PROMO
		, o.ID_CONTACT
		, CONTROL_GROUP = max(o.CONTROL_GROUP)
		, CRM_GUID = max(o.CRM_GUID)
into #src
from I_PROMO_OFFER as o (nolock)
where o.ID_PROMO in (102202, 102203) and o.ID_COMPANY = 1
group by o.ID_PROMO, o.ID_CONTACT		-- под NOLOCK строка, которую в этот момент обновляет «MCI List to ML», может прочитаться дважды

-- Отток и Спящие: клиент — в одном из двух списков серий
if exists (select ID_CONTACT from #src group by ID_CONTACT having count(*) > 1)
begin
	raiserror(N'102209/102211: клиент есть и в 102202, и в 102203 — копии не сделаны', 16, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT t.ID_PROMO, s.ID_CONTACT, s.CONTROL_GROUP, 1, 0, 1, s.CRM_GUID, 1
from #src as s
	cross join (values (102209), (102211)) as t (ID_PROMO)

select	ID_PROMO
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from I_PROMO_OFFER (nolock)
where ID_PROMO in (102209, 102211)
group by ID_PROMO
order by ID_PROMO
GO


-- ==================================================================================
-- 4. КОПИЯ 102210 ← 102208 (ЦГ и КГ те же)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-13'
begin
	raiserror(N'102210: акция прошла — копия не делается', 10, 1)
	return
end
if not exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102208)
begin
	raiserror(N'102210: нет списка 102208 — копия не сделана, раннер повторит', 16, 1)
	return
end
if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = 102210)
begin
	raiserror(N'102210: список уже в I_PROMO_OFFER — копия пропущена', 10, 1)
	return
end

INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
SELECT 102210, ID_CONTACT, max(CONTROL_GROUP), 1, 0, 1, max(CRM_GUID), 1
from I_PROMO_OFFER (nolock)
where ID_PROMO = 102208 and ID_COMPANY = 1
group by ID_CONTACT

select	ID_PROMO = 102210
		, [Клиентов на отправку] = sum(iif(CONTROL_GROUP = 0, 1, 0))
		, [КГ] = sum(iif(CONTROL_GROUP = 1, 1, 0))
from I_PROMO_OFFER (nolock)
where ID_PROMO = 102210
GO
