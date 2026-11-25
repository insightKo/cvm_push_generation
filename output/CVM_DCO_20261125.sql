-- CVM · ДЦО на день: пуш ср 25.11.2026 · 48 акций 101644–101691 · Активные, Новые · механика «Коммуникация»
-- ДЦО 25.11 по кластерам офлайна (присвоение 22.11) — подбор как 18.11: каждому кластеру до 6 товаров еды и до 6 нон-фуда из
--   действующих 25.11 ДЦО (письма до 24.11, новые условия с 25.11), которые кластер берёт чаще среднего; товар — самый покупаемый
--   кластером в округе; без категорий ДЦО 18.11, «Перекусов на ходу» 24–29.11, воскресного нон-фуда и своих кешбэков кластеров.
-- Новое деление (по эффекту ДЦО 30.10, 11.11, 18.11 — 8 млн отправок, эффект в целом ноль): пуш получают только
--   1) «в срок» — клиенты, у которых с последней покупки прошёл их обычный интервал (28 дн. ÷ дней с покупкой за 28 дн.) и не больше
--      чем в 1,5 раза; 2) кластер «Большая закупка продуктов» с покупками за 28 дн. Кто только что был, давно не был и без покупок
--      за 28 дн. — без пуша. Сегменты 1–3 с пушем и приложением, ЦФО и СЗФО, с кластером; без получателей пуша 101573 на 25.11.
-- Раздача внутри кластера по правилам 11.11 и 18.11: покупал за 6 недель категорию товара кластера — каскадом от редкой к частой;
--   нет — товар из группы справочника CVM, где больше всего купленных за 6 недель категорий; нет — категория за 52 недели;
--   остаток — товар кластера по умолчанию (еда, место 1).
-- Раздачу считал портал на российском сервере (снимок клиентов 22.11, чеки по 24.11) и положил в базу списков портала
--   (lists.dco_20261125: id_promo, id_contact; 661 337 строк, клиент один раз). Скрипт читает её через связанный сервер CVM_PORTAL.
-- Стандартная сборка: + I_CONTACT (HAS_PUSH = 1, TOKENS = 1) минус I_GLOBAL_CG; КГ 5% (RN/20) по BUDGET — по каждой акции отдельно.
-- LOAD_TO_ML = 2 (PUSH-коммуникация, в Manzana Online не идёт), LOAD_TO_MC = 1 (PUSH) — как ДЦО 30.10, 11.11 и 18.11.
--
-- Скрипт для задания CVM_API_nightly (обменник): раннер выполняет файл, пока он не пройдёт без ошибки, поэтому:
--   · после дня акции (позже 25.11.2026) — ничего не делается;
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
-- 1. ШАПКИ 101644–101691 В I_PROMO (заводятся, только если их нет)
-- ==================================================================================

if cast(getdate() as date) > '2026-11-25'
begin
	raiserror(N'DCO 25.11: promo day is over - headers skipped, file can be removed', 10, 1)
	return
end

declare @d date = '2026-11-25'		-- старт и финиш (ср)

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, -6, @d), dateadd(day, -1, @d), @d, @d, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, @d), dateadd(day, +4, @d)
	 , N'PUSH', N'Активные, Новые', 4, null, (select MECHANICS from dbo.I_MECHANICS (nolock) where ID_MECHANICS = 7), 7, 1, null, null, N'CVM', 1, v.PROMO_NAME_ML
from (values
	  (101644, N'ДЦО Плов Take it -15%', N'101644_ДЦО Плов Take it 15')
	, (101645, N'ДЦО Lipton газированный -70% на второй', N'101645_ДЦО Lipton газированный второй 70')
	, (101646, N'ДЦО Вода Галерея источников -50% на второй', N'101646_ДЦО Вода Галерея второй 50')
	, (101647, N'ДЦО Виноград Тайфи -17%', N'101647_ДЦО Виноград Тайфи 17')
	, (101648, N'ДЦО Молоко Домик в деревне -12%', N'101648_ДЦО Молоко Домик в деревне 12')
	, (101649, N'ДЦО Лапша Роллтон -25%', N'101649_ДЦО Лапша Роллтон 25')
	, (101650, N'ДЦО Хлеб Даниловский ЦФО -17%', N'101650_ДЦО Хлеб Даниловский ЦФО 17')
	, (101651, N'ДЦО Хлебушки заварные СЗФО -20%', N'101651_ДЦО Хлебушки заварные СЗФО 20')
	, (101652, N'ДЦО Творог Домик в деревне ЦФО -70% на второй', N'101652_ДЦО Творог Домик ЦФО второй 70')
	, (101653, N'ДЦО Творог Простоквашино СЗФО -18%', N'101653_ДЦО Творог Простоквашино СЗФО 18')
	, (101654, N'ДЦО Кукуруза Bonduelle -23%', N'101654_ДЦО Кукуруза Bonduelle 23')
	, (101655, N'ДЦО Брокколи Агама -20% на второй', N'101655_ДЦО Брокколи Агама второй 20')
	, (101656, N'ДЦО Баклажаны -9%', N'101656_ДЦО Баклажаны 9')
	, (101657, N'ДЦО Паштет Рублевский -70% на второй', N'101657_ДЦО Паштет Рублевский второй 70')
	, (101658, N'ДЦО Фасоль Круглое лето -10%', N'101658_ДЦО Фасоль Круглое лето 10')
	, (101659, N'ДЦО Шампиньоны -16%', N'101659_ДЦО Шампиньоны 16')
	, (101660, N'ДЦО Туалетная бумага Papia -8%', N'101660_ДЦО Туалетная бумага Papia 8')
	, (101661, N'ДЦО Grass для ванной -9%', N'101661_ДЦО Grass для ванной 9')
	, (101662, N'ДЦО Щётка Biomed ЦФО -15%', N'101662_ДЦО Щётка Biomed ЦФО 15')
	, (101663, N'ДЦО Щётка Biomed СЗФО -29%', N'101663_ДЦО Щётка Biomed СЗФО 29')
	, (101664, N'ДЦО Салфетки Солнце и Луна -19%', N'101664_ДЦО Салфетки Солнце и Луна 19')
	, (101665, N'ДЦО Яблоки красные -23%', N'101665_ДЦО Яблоки красные 23')
	, (101666, N'ДЦО Картофель белорусский -16%', N'101666_ДЦО Картофель белорусский 16')
	, (101667, N'ДЦО Морковь -30% на второй', N'101667_ДЦО Морковь второй 30')
	, (101668, N'ДЦО Апельсины -20%', N'101668_ДЦО Апельсины 20')
	, (101669, N'ДЦО Сыр чечил -70% на второй', N'101669_ДЦО Сыр чечил второй 70')
	, (101670, N'ДЦО Сыр Российский Хуторок -19%', N'101670_ДЦО Сыр Российский Хуторок 19')
	, (101671, N'ДЦО Томаты черри -11%', N'101671_ДЦО Томаты черри 11')
	, (101672, N'ДЦО Сыр Адыгейский Хуторок -20%', N'101672_ДЦО Сыр Адыгейский Хуторок 20')
	, (101673, N'ДЦО Авокадо Хаас -20%', N'101673_ДЦО Авокадо Хаас 20')
	, (101674, N'ДЦО Морковь по-корейски -8%', N'101674_ДЦО Морковь по корейски 8')
	, (101675, N'ДЦО Жидкая карамель -20% на второй', N'101675_ДЦО Жидкая карамель второй 20')
	, (101676, N'ДЦО Геркулес Монастырский ЦФО -12%', N'101676_ДЦО Геркулес Монастырский ЦФО 12')
	, (101677, N'ДЦО Геркулес Монастырский СЗФО -14%', N'101677_ДЦО Геркулес Монастырский СЗФО 14')
	, (101678, N'ДЦО Чернослив в глазури -21%', N'101678_ДЦО Чернослив в глазури 21')
	, (101679, N'ДЦО Майонез Мистер Рикко -70% на второй', N'101679_ДЦО Майонез Рикко второй 70')
	, (101680, N'ДЦО Nescafe Gold -10%', N'101680_ДЦО Nescafe Gold 10')
	, (101681, N'ДЦО Вода Горная вершина -70% на второй', N'101681_ДЦО Вода Горная вершина второй 70')
	, (101682, N'ДЦО Сырок глазированный -50% на второй', N'101682_ДЦО Сырок глазированный второй 50')
	, (101683, N'ДЦО Йогурт O!Life -70% на второй', N'101683_ДЦО Йогурт O Life второй 70')
	, (101684, N'ДЦО Томаты Дядя Ваня -12%', N'101684_ДЦО Томаты Дядя Ваня 12')
	, (101685, N'ДЦО Картофель фри -70% на второй', N'101685_ДЦО Картофель фри второй 70')
	, (101686, N'ДЦО Тесто слоёное -70% на второй', N'101686_ДЦО Тесто слоёное второй 70')
	, (101687, N'ДЦО Гречка Националь -20%', N'101687_ДЦО Гречка Националь 20')
	, (101688, N'ДЦО Крекер TUC -15%', N'101688_ДЦО Крекер TUC 15')
	, (101689, N'ДЦО Паштет Hame -70% на второй', N'101689_ДЦО Паштет Hame второй 70')
	, (101690, N'ДЦО Крем-мыло Aura -18%', N'101690_ДЦО Крем мыло Aura 18')
	, (101691, N'ДЦО Масло Вкуснотеево -28%', N'101691_ДЦО Масло Вкуснотеево 28')
	) v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML)
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)
GO


-- ==================================================================================
-- 2. СБОРКА СПИСКОВ 101644–101691
-- ==================================================================================

SET XACT_ABORT ON

-- защита: день акции прошёл — блок пропускается
if cast(getdate() as date) > '2026-11-25'
begin
	raiserror(N'DCO 25.11: promo day is over - lists skipped, file can be removed', 10, 1)
	return
end
-- защита: все 48 шапок в I_PROMO (раздел 1) и номер не занят чужой акцией (уникальности ID_PROMO в I_PROMO нет)
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_PROMO between 101644 and 101691 and ID_COMPANY = 1) < 48
	or exists (select 1 from I_PROMO (nolock) where ID_PROMO between 101644 and 101691 and ID_COMPANY = 1 and isnull(PROMO_NAME, N'') not like N'ДЦО %')
begin
	raiserror(N'DCO 25.11: headers 101644-101691 missing or number taken by another promo - nothing written', 16, 1)
	return
end

-- раздача на 25.11 (ru: cvm-api:/tmp/dco2511/assign25.log) — эталон для сверки чтения и для защиты 80%
drop table if exists #ref
create table #ref (ID_PROMO int not null primary key, N_REF int not null)
insert into #ref (ID_PROMO, N_REF) values
	  (101644,    3640), (101645,    6221), (101646,   18817), (101647,   49544), (101648,   26636), (101649,   18729), (101650,    7713)
	, (101651,    2509), (101652,   19761), (101653,    7605), (101654,    5842), (101655,    3774), (101656,   20360), (101657,    6640)
	, (101658,   16390), (101659,    5246), (101660,   35080), (101661,    6521), (101662,    5388), (101663,    1399), (101664,    9463)
	, (101665,    9549), (101666,    6383), (101667,   13951), (101668,   16478), (101669,   58550), (101670,   67933), (101671,   38847)
	, (101672,   16460), (101673,   14152), (101674,   47177), (101675,    4422), (101676,    4915), (101677,    1002), (101678,    4468)
	, (101679,    8287), (101680,    5661), (101681,    2109), (101682,     696), (101683,    2395), (101684,    2833), (101685,    3346)
	, (101686,    6100), (101687,   10220), (101688,    8844), (101689,   22298), (101690,    3348), (101691,    3635)

-- акции, списки которых уже записаны, — пропускаются
drop table if exists #done
select r.ID_PROMO
into #done
from #ref r
where exists (select 1 from I_PROMO_OFFER o (nolock) where o.ID_PROMO = r.ID_PROMO)

if (select count(*) from #done) = 48
begin
	raiserror(N'DCO 25.11: all 48 lists already in I_PROMO_OFFER - skipped', 10, 1)
	return
end

declare @msg nvarchar(400)

-- проверок и ожиданий ночного задания нет (Елена 01.11.2026): список собирается сразу

-- раздача из базы списков портала (661 337 строк, клиент один раз)
drop table if exists #o
create table #o (ID_PROMO int not null, ID_CONTACT int not null, index cci_o clustered columnstore)

-- динамическим SQL: текст OPENQUERY — константа, ошибка связи падает здесь же, ничего не записано
exec sys.sp_executesql N'insert into #o (ID_PROMO, ID_CONTACT)
select id_promo, id_contact
from openquery(CVM_PORTAL, ''select id_promo, id_contact from lists.dco_20261125'')'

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
	set @msg = concat(N'DCO 25.11: read ', @n, N' rows from portal lists, expected ', @n_ref, N' distinct by 48 lists as in #ref - nothing written')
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
	set @msg = (select top 1 concat(N'DCO 25.11: list ', r.ID_PROMO, N' has ', isnull(x.N, 0), N' clients - less than 80%% of ', r.N_REF, N', nothing written')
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


-- КГ 5% по каждой акции: страты RN/20 по MIN_DATA, COST_DISCOUNT, LAST_DATA, из страты одна случайная строка;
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
		, SEGMENT = RN/20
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
	set @msg = concat(N'DCO 25.11: CG iteration ', @iter, N', accepted ', (select count(*) from #ok), N' of ', 48 - (select count(*) from #done))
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
		set @msg = concat(N'DCO 25.11: list ', @id, N' written by another run - skipped')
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


-- сводка по всем 48 акциям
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
			   where ID_PROMO between 101644 and 101691 and ID_COMPANY = 1 and ID_ORGANIZATION = 1
			   group by ID_PROMO) o
	on o.ID_PROMO = p.ID_PROMO
where p.ID_PROMO between 101644 and 101691 and p.ID_COMPANY = 1
order by p.ID_PROMO

-- КГ подобралась не у всех — ошибка, через 10 минут повтор только по оставшимся
if exists (select 1 from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok))
begin
	set @msg = concat(N'DCO 25.11: CG not found in ', @iter, N' iterations for ', (select count(*) from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok)), N' lists - will retry')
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
