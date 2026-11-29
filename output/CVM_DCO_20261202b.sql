-- CVM · ДЦО на день, ДОБАВКА: пуш ср 02.12.2026 · 34 акций 101709–101743 · Активные, Новые · механика «Коммуникация»
-- Решение Елены 30.11 «3 б»: к 65 акциям 101644–101708 (скрипт CVM_DCO_20261202, списки записаны 29.11) добавить ещё 34 —
--   следующие места 66–100 того же подбора под наибольший охват базы своими товарами; получают их только клиенты,
--   которых нет в списках 101644–101708. Первые 65 списков этот скрипт не трогает.
--   Номер 101726 (Нескафе Раф 3в1) снят 30.11: растворимый кофе не промотируем; его клиенты отданы следующему своему товару добавки.
-- Правило «свой товар ДЦО» то же (решение Елены 29.11 «1 а, 2 б»): клиент получает пуш про товар ДЦО, который сам покупал
--   за 6 недель (18.10–28.11), — один, самый частый в его покупках среди 34 акций добавки (при равенстве — глубже скидка,
--   затем свежее покупка). Товары — из того же отбора действующих 02.12 ДЦО ЦФО/СЗФО (закрытия с 28.11 и 29.11 учтены).
-- База: тот же снимок клиентов 28.11 — сегменты 1–3 с пушем и приложением, город любимого магазина ЦФО или СЗФО.
-- Раздачу считал портал на российском сервере и положил в базу списков портала
--   (lists.dco_20261202b: id_promo, id_contact; 152 892 строк, клиент один раз). Скрипт читает её через связанный сервер CVM_PORTAL.
-- Стандартная сборка: + I_CONTACT (HAS_PUSH = 1, TOKENS = 1) минус I_GLOBAL_CG; КГ 10% (RN/10) по BUDGET — по каждой акции отдельно.
-- LOAD_TO_ML = 2 (PUSH-коммуникация, в Manzana Online не идёт), LOAD_TO_MC = 1 (PUSH) — как ДЦО 101644–101708.
--
-- Скрипт для задания CVM_API_nightly (обменник): раннер выполняет файл, пока он не пройдёт без ошибки, поэтому:
--   · после дня акции (позже 02.12.2026) — ничего не делается;
--   · шапки I_PROMO заводятся, только если их нет;
--   · акция, список которой уже есть в I_PROMO_OFFER, пропускается — повторный прогон её не задвоит;
--   · из базы списков прочитано не столько строк по акциям, сколько в раздаче → ошибка, ничего не пишется;
--   · у акции после сборки меньше 80% раздачи → ошибка, ничего не пишется;
--   · КГ акции не подобралась за 1 000 итераций → списки сошедшихся акций записываются, в конце ошибка —
--     через 10 минут повтор только по оставшимся.
-- Выгрузки CRM_GUID здесь нет: списки в Campaign грузит робот из базы списков после согласования в портале.

SET QUOTED_IDENTIFIER ON
SET ANSI_NULLS ON
SET ANSI_WARNINGS ON
SET ARITHABORT ON
SET NOCOUNT ON
GO

USE mci_model
GO


-- ==================================================================================
-- 1. ШАПКИ 101709–101743 В I_PROMO (заводятся, только если их нет)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-02'
begin
	raiserror(N'DCO 02.12 add: promo day is over - headers skipped, file can be removed', 10, 1)
	return
end

declare @d date = '2026-12-02'		-- старт и финиш (ср)

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, -6, @d), dateadd(day, -1, @d), @d, @d, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, @d), dateadd(day, +4, @d)
	 , N'PUSH', N'Активные, Новые', 4, null, (select MECHANICS from dbo.I_MECHANICS (nolock) where ID_MECHANICS = 7), 7, 1, null, null, N'CVM', 1, v.PROMO_NAME_ML
from (values
	  (101709, N'ДЦО Свёкла варёная -8%', N'101709_ДЦО Свёкла варёная 8')
	, (101710, N'ДЦО Шоколад Alpen Gold -30% на второй', N'101710_ДЦО Шоколад Alpen Gold второй 30')
	, (101711, N'ДЦО Биойогурт Актибио вишня -36%', N'101711_ДЦО Биойогурт Актибио вишня 36')
	, (101712, N'ДЦО Сыр Российский Брест-Литовск 130 г -22%', N'101712_ДЦО Сыр Брест Литовск 130 22')
	, (101713, N'ДЦО Конфеты Отломи Акконд -14%', N'101713_ДЦО Конфеты Отломи Акконд 14')
	, (101714, N'ДЦО Сыр Финский Брест-Литовск -10%', N'101714_ДЦО Сыр Финский 10')
	, (101715, N'ДЦО Лапша Роллтон яичная -18%', N'101715_ДЦО Лапша Роллтон яичная 18')
	, (101716, N'ДЦО Ветчина Империя вкуса с индейкой -11%', N'101716_ДЦО Ветчина Империя вкуса 11')
	, (101717, N'ДЦО Крабовое мясо Vici -40% на второй', N'101717_ДЦО Крабовое мясо Vici второй 40')
	, (101718, N'ДЦО Пирожное Медвежонок Барни -12%', N'101718_ДЦО Пирожное Медвежонок Барни 12')
	, (101719, N'ДЦО Сырок А.Ростагрокомплекс ванильный -50% на второй', N'101719_ДЦО Сырок ваниль второй 50')
	, (101720, N'ДЦО Ватрушка с творогом Коломенское ЦФО -70% на второй', N'101720_ДЦО Ватрушка ЦФО второй 70')
	, (101721, N'ДЦО Сыр Гауда Брест-Литовск -10%', N'101721_ДЦО Сыр Гауда 10')
	, (101722, N'ДЦО Вода Новотерская ЦФО -16%', N'101722_ДЦО Вода Новотерская ЦФО 16')
	, (101723, N'ДЦО Напиток Сенежская лимон-мята -22%', N'101723_ДЦО Сенежская лимон мята 22')
	, (101724, N'ДЦО Сельдь Vici к картошке -40% на второй', N'101724_ДЦО Сельдь Vici второй 40')
	, (101725, N'ДЦО Печенье Коржик Дымка -14%', N'101725_ДЦО Печенье Коржик Дымка 14')
	, (101727, N'ДЦО Грецкий орех -16%', N'101727_ДЦО Грецкий орех 16')
	, (101728, N'ДЦО Филе минтая Бореалис -23%', N'101728_ДЦО Филе минтая Бореалис 23')
	, (101729, N'ДЦО Плов Take it с курицей -15%', N'101729_ДЦО Плов Take it с курицей 15')
	, (101730, N'ДЦО Пельмени Сибирская коллекция -70% на второй', N'101730_ДЦО Пельмени Сибирские второй 70')
	, (101731, N'ДЦО Морковь мытая -30% на второй', N'101731_ДЦО Морковь мытая второй 30')
	, (101732, N'ДЦО Сыр Тильзитер Брест-Литовск -10%', N'101732_ДЦО Сыр Тильзитер 10')
	, (101733, N'ДЦО Сок Сады Придонья яблочный -21%', N'101733_ДЦО Сок Сады Придонья яблочный 21')
	, (101734, N'ДЦО Сыр творожный Экомилк -70% на второй', N'101734_ДЦО Творожный Экомилк второй 70')
	, (101735, N'ДЦО Печенье Яшкино Американское -28%', N'101735_ДЦО Печенье Американское 28')
	, (101736, N'ДЦО Сосиски Классические Велком -15%', N'101736_ДЦО Сосиски Велком 15')
	, (101737, N'ДЦО Колбаса Папа может Молочная -16%', N'101737_ДЦО Колбаса Папа может 16')
	, (101738, N'ДЦО Коса копчёная Хуторок -20%', N'101738_ДЦО Коса Хуторок 20')
	, (101739, N'ДЦО Сливки порционные Эрманн -20% на второй', N'101739_ДЦО Сливки Эрманн второй 20')
	, (101740, N'ДЦО Сыр Вкуснотеево сливочный -28%', N'101740_ДЦО Сыр Вкуснотеево сливочный 28')
	, (101741, N'ДЦО Пудинг Эрманн шоколадный -50% на второй', N'101741_ДЦО Пудинг Эрманн второй 50')
	, (101742, N'ДЦО Kinder Сюрприз сюжетный -70% на второй', N'101742_ДЦО Kinder сюжет второй 70')
	, (101743, N'ДЦО Рулет Русский бисквит -50% на второй', N'101743_ДЦО Рулет Русский второй 50')
	) v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML)
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)
GO


-- ==================================================================================
-- 2. СБОРКА СПИСКОВ 101709–101743
-- ==================================================================================

SET XACT_ABORT ON

-- защита: день акции прошёл — блок пропускается
if cast(getdate() as date) > '2026-12-02'
begin
	raiserror(N'DCO 02.12 add: promo day is over - lists skipped, file can be removed', 10, 1)
	return
end
-- защита: все 34 шапок в I_PROMO (раздел 1) и номер не занят чужой акцией (уникальности ID_PROMO в I_PROMO нет)
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_PROMO between 101709 and 101743 and ID_COMPANY = 1) < 34
	or exists (select 1 from I_PROMO (nolock) where ID_PROMO between 101709 and 101743 and ID_COMPANY = 1 and isnull(PROMO_NAME, N'') not like N'ДЦО %')
begin
	raiserror(N'DCO 02.12 add: headers 101709-101743 missing or number taken by another promo - nothing written', 16, 1)
	return
end

-- раздача добавки на 02.12 (ru: cvm-api:/tmp/dco0212b, dco02b_pull) — эталон для сверки чтения и для защиты 80%
drop table if exists #ref
create table #ref (ID_PROMO int not null primary key, N_REF int not null)
insert into #ref (ID_PROMO, N_REF) values
	  (101709,    4684), (101710,    5093), (101711,    5629), (101712,    5226), (101713,    4880), (101714,    4484), (101715,    5100)
	, (101716,    4644), (101717,    4493), (101718,    4469), (101719,    4948), (101720,    5051), (101721,    4158), (101722,    4588)
	, (101723,    4815), (101724,    4196), (101725,    4406), (101727,    4479), (101728,    4679), (101729,    4263), (101730,    4308)
	, (101731,    3868), (101732,    4043), (101733,    4405), (101734,    4231), (101735,    4579), (101736,    4067), (101737,    4292)
	, (101738,    4240), (101739,    3774), (101740,    4465), (101741,    4183), (101742,    4255), (101743,    3897)

-- акции, списки которых уже записаны, — пропускаются
drop table if exists #done
select r.ID_PROMO
into #done
from #ref r
where exists (select 1 from I_PROMO_OFFER o (nolock) where o.ID_PROMO = r.ID_PROMO)

if (select count(*) from #done) = 34
begin
	raiserror(N'DCO 02.12 add: all 34 lists already in I_PROMO_OFFER - skipped', 10, 1)
	return
end

declare @msg nvarchar(400)

-- проверок и ожиданий ночного задания нет (Елена 01.11.2026): список собирается сразу

-- раздача из базы списков портала (152 892 строк, клиент один раз)
drop table if exists #o
create table #o (ID_PROMO int not null, ID_CONTACT int not null, index cci_o clustered columnstore)

-- динамическим SQL: текст OPENQUERY — константа, ошибка связи падает здесь же, ничего не записано
exec sys.sp_executesql N'insert into #o (ID_PROMO, ID_CONTACT)
select id_promo, id_contact
from openquery(CVM_PORTAL, ''select id_promo, id_contact from lists.dco_20261202b'')'

-- сверка чтения по каждой акции с раздачей: чужой номер из таблицы портала не доходит до записи
declare @n bigint = (select count(*) from #o)
declare @n_ref bigint = (select sum(N_REF) from #ref)
if exists (select 1
		   from #ref r
		   full join (select ID_PROMO, N = count(*) from #o group by ID_PROMO) o
		   on o.ID_PROMO = r.ID_PROMO
		   where r.ID_PROMO is null or o.ID_PROMO is null or o.N <> r.N_REF)
	or (select count(distinct ID_CONTACT) from #o) <> @n
begin
	set @msg = concat(N'DCO 02.12 add: read ', @n, N' rows from portal lists, expected ', @n_ref, N' distinct by 34 lists as in #ref - nothing written')
	raiserror(@msg, 16, 1)
	return
end

drop table if exists #x

select o.ID_PROMO
		, o.ID_CONTACT
		, CONTROL_GROUP = 0
		, ID_ORGANIZATION = 1
		, LOAD_TO_ML = 2
		, ID_COMPANY = 1
		, b.CRM_GUID
		, LOAD_TO_MC = 1
into #x
from	  #o as o
		inner join I_CONTACT as b (nolock)
		on o.ID_CONTACT = b.ID_CONTACT
		and b.ID_COMPANY = 1
		left join I_GLOBAL_CG as c (nolock)
		on o.ID_CONTACT = c.ID_CONTACT
where b.HAS_PUSH = 1 and b.TOKENS = 1
and c.ID_CONTACT is null
and o.ID_PROMO not in (select ID_PROMO from #done)
group by o.ID_PROMO
		, o.ID_CONTACT
		, b.CRM_GUID

create clustered columnstore index cci on #x

-- защита: у акции после сборки меньше 80% раздачи — неполное чтение, ничего не пишем
if exists (select 1
		   from #ref r
		   left join (select ID_PROMO, N = count(distinct ID_CONTACT) from #x group by ID_PROMO) x
		   on x.ID_PROMO = r.ID_PROMO
		   where r.ID_PROMO not in (select ID_PROMO from #done)
		   and isnull(x.N, 0) < 0.8 * r.N_REF)
begin
	set @msg = (select top 1 concat(N'DCO 02.12 add: list ', r.ID_PROMO, N' has ', isnull(x.N, 0), N' clients - less than 80%% of ', r.N_REF, N', nothing written')
				from #ref r
				left join (select ID_PROMO, N = count(distinct ID_CONTACT) from #x group by ID_PROMO) x
				on x.ID_PROMO = r.ID_PROMO
				where r.ID_PROMO not in (select ID_PROMO from #done)
				and isnull(x.N, 0) < 0.8 * r.N_REF
				order by r.ID_PROMO)
	raiserror(@msg, 16, 1)
	return
end


drop table if exists #t

select	a.ID_PROMO
		, a.ID_CONTACT
		, COST_DISCOUNT = round(sum(b.BUDGET)/10,0)
		, COST_DISCOUNT1 = sum(b.BUDGET)
		, MIN_DATA = min(b.FIRST_DATA)
		, LAST_DATA = max(b.LAST_DATA)
into #t
from	(select distinct ID_PROMO, ID_CONTACT, ID_COMPANY from #x) as a
	join I_CVM_CONTACT b (nolock)
		on a.ID_CONTACT = b.ID_CONTACT
		and a.ID_COMPANY = b.ID_COMPANY
		and b.ID_ORGANIZATION = 1
where b.ID_CONTACT <> 0
group by a.ID_PROMO, a.ID_CONTACT

create clustered columnstore index cci on #t


-- КГ 10% по каждой акции: страты RN/10 по MIN_DATA, COST_DISCOUNT, LAST_DATA, из страты одна случайная строка;
-- акция принята, когда средний COST_DISCOUNT1 в КГ отличается от ЦГ меньше чем на 0,05%; дальше перебираются только
-- непринятые акции
drop table if exists #cg
create table #cg (ID_PROMO int not null, ID_CONTACT int not null)
drop table if exists #ok
create table #ok (ID_PROMO int not null primary key, ERR float not null, ITER int not null)

-- потолок 2 ч: сошедшиеся КГ записываются до таймаута sqlcmd -t 10800, остальные — повтором
declare @iter int = 0, @t0 datetime2 = sysdatetime()

while @iter < 1000
	and datediff(second, @t0, sysdatetime()) < 7200
	and exists (select 1 from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok))
begin

set @iter += 1

drop table if exists #local_cg

;with x as
(
select t.ID_PROMO
		, t.ID_CONTACT
		, RN = ROW_NUMBER() over (partition by t.ID_PROMO order by t.MIN_DATA, t.COST_DISCOUNT, t.LAST_DATA)
from #t t
where t.ID_PROMO not in (select ID_PROMO from #ok)
), a as (
select ID_PROMO
		, ID_CONTACT
		, SEGMENT = RN/10
from x
), n as (
select ID_PROMO
		, ID_CONTACT
		, R = ROW_NUMBER() over (partition by ID_PROMO, SEGMENT order by newid())
from a
)
select ID_PROMO
		, ID_CONTACT
into #local_cg
from n
where R = 1

drop table if exists #stat;
;with t as (
select c.ID_PROMO
		, CG = IIF(b.ID_CONTACT is not NULL, 1, 0)
		, COST_DISCOUNT1 = cast(c.COST_DISCOUNT1 as float)
from	#t as c
		left join #local_cg as b
		on c.ID_PROMO = b.ID_PROMO
		and c.ID_CONTACT = b.ID_CONTACT
where c.ID_PROMO not in (select ID_PROMO from #ok)
)
select	ID_PROMO
		, CG
		, COST_DISCOUNT = sum(COST_DISCOUNT1) / count(*)
into #stat
from t
group by ID_PROMO, CG
;

insert into #ok (ID_PROMO, ERR, ITER)
select a.ID_PROMO
		, abs(a.COST_DISCOUNT - b.COST_DISCOUNT) / a.COST_DISCOUNT
		, @iter
from #stat a
	join #stat b
		on a.ID_PROMO = b.ID_PROMO
		and a.CG = 0
		and b.CG = 1
where a.COST_DISCOUNT <> 0
and abs(a.COST_DISCOUNT - b.COST_DISCOUNT) / a.COST_DISCOUNT < 0.0005

insert into #cg (ID_PROMO, ID_CONTACT)
select l.ID_PROMO, l.ID_CONTACT
from #local_cg l
	join #ok k
		on k.ID_PROMO = l.ID_PROMO
		and k.ITER = @iter

if @iter % 20 = 0
begin
	set @msg = concat(N'DCO 02.12 add: CG iteration ', @iter, N', accepted ', (select count(*) from #ok), N' of ', 34 - (select count(*) from #done))
	raiserror(@msg, 0, 1) with nowait
end

end

select k.ID_PROMO, k.ERR, k.ITER from #ok k order by k.ID_PROMO


UPDATE d
SET CONTROL_GROUP = 1
from	#cg as a
		inner join #x as d
		on a.ID_PROMO = d.ID_PROMO
		and a.ID_CONTACT = d.ID_CONTACT


-- запись: по акции одной вставкой, только принятые КГ; акцию, записанную другим запуском, пропускаем
declare @id int
declare c cursor local fast_forward for select ID_PROMO from #ok order by ID_PROMO
open c
fetch next from c into @id
while @@FETCH_STATUS = 0
begin
	if exists (select 1 from I_PROMO_OFFER (nolock) where ID_PROMO = @id)
	begin
		set @msg = concat(N'DCO 02.12 add: list ', @id, N' written by another run - skipped')
		raiserror(@msg, 10, 1)
	end
	else
	begin
		INSERT INTO I_PROMO_OFFER (ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC)
		SELECT ID_PROMO, ID_CONTACT, CONTROL_GROUP, ID_ORGANIZATION, LOAD_TO_ML, ID_COMPANY, CRM_GUID, LOAD_TO_MC
		from #x
		where ID_PROMO = @id
		OPTION (RECOMPILE)
	end
	fetch next from c into @id
end
close c
deallocate c


-- сводка по всем 34 акциям
select p.ID_PROMO
		, [Название списка] = p.PROMO_NAME_ML
		, [Клиентов на отправку] = isnull(o.N0, 0)
		, [КГ] = isnull(o.N1, 0)
		, [Дата старта] = p.START_DATE
		, [Загрузка в Манзана Онлайн] = N'нет'
from I_PROMO p (nolock)
	left join (select ID_PROMO
					, N0 = count(distinct case when CONTROL_GROUP = 0 then ID_CONTACT end)
					, N1 = count(distinct case when CONTROL_GROUP = 1 then ID_CONTACT end)
			   from I_PROMO_OFFER with (nolock)
			   where ID_PROMO between 101709 and 101743 and ID_COMPANY = 1 and ID_ORGANIZATION = 1
			   group by ID_PROMO) o
	on o.ID_PROMO = p.ID_PROMO
where p.ID_PROMO between 101709 and 101743 and p.ID_COMPANY = 1
order by p.ID_PROMO

-- КГ подобралась не у всех — ошибка, через 10 минут повтор только по оставшимся
if exists (select 1 from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok))
begin
	set @msg = concat(N'DCO 02.12 add: CG not found in ', @iter, N' iterations for ', (select count(*) from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok)), N' lists - will retry')
	raiserror(@msg, 16, 1)
	return
end
GO


-- ==================================================================================
-- УБОРКА ВРЕМЕННЫХ ТАБЛИЦ СЕССИИ
-- ==================================================================================

drop table if exists #ref
drop table if exists #done
drop table if exists #o
drop table if exists #x
drop table if exists #t
drop table if exists #cg
drop table if exists #ok
drop table if exists #local_cg
drop table if exists #stat
GO
