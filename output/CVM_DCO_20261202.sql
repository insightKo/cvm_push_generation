-- CVM · ДЦО на день: пуш ср 02.12.2026 · 65 акций 101644–101708 · Активные, Новые · механика «Коммуникация»
-- Новое правило «свой товар ДЦО» (решение Елены 29.11.2026 «1 а, 2 б» по разбору ДЦО 11.11 и 18.11: показанный товар брали
--   только 4 % получателей, покупку товара пуш не изменил): клиент получает пуш про товар ДЦО, который сам покупал за 6 недель
--   (18.10–28.11), — один, самый частый в его покупках (при равенстве — глубже скидка, затем свежее покупка). Кластеры не участвуют.
-- Товары — действующие 02.12 ДЦО ЦФО/СЗФО (формы и Тотал по письмам до 27.11; закрытия с 28.11 и 29.11 из писем 26.11 учтены),
--   «по карте» / «скидка» от 8 % и «на второй», акция не кончается раньше 05.12; без алкоголя, табака, энергетиков.
--   Набор из 65 акций подобран под наибольший охват базы своими товарами; клиент без своего товара в наборе пуш не получает.
-- База: сегменты 1–3 с пушем и приложением, город любимого магазина ЦФО или СЗФО (снимок клиентов 28.11); других пушей 02.12 нет.
-- Раздачу считал портал на российском сервере и положил в базу списков портала
--   (lists.dco_20261202: id_promo, id_contact; 1 768 348 строк, клиент один раз). Скрипт читает её через связанный сервер CVM_PORTAL.
-- Стандартная сборка: + I_CONTACT (HAS_PUSH = 1, TOKENS = 1) минус I_GLOBAL_CG; КГ 10% (RN/10) по BUDGET — по каждой акции отдельно
--   (решение Елены 29.11: КГ 10 %, главная мера — покупка своего товара, затем приход и ТО).
-- LOAD_TO_ML = 2 (PUSH-коммуникация, в Manzana Online не идёт), LOAD_TO_MC = 1 (PUSH) — как ДЦО 30.10, 11.11 и 18.11.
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
-- 1. ШАПКИ 101644–101708 В I_PROMO (заводятся, только если их нет)
-- ==================================================================================

if cast(getdate() as date) > '2026-12-02'
begin
	raiserror(N'DCO 02.12: promo day is over - headers skipped, file can be removed', 10, 1)
	return
end

declare @d date = '2026-12-02'		-- старт и финиш (ср)

insert into I_PROMO (START_DATE_FROM, FINISH_DATE_FROM, START_DATE, FINISH_DATE, ID_PROMO, PROMO_NAME, START_DATE_AFTER, FINISH_DATE_AFTER, CHANNEL, SEGMENT, ID_SEGMENT, CORE_MESSAGE, MECHANICS, ID_MECHANICS, ID_CHANNEL, CATEGORY_FOR_CLIENT, ID_CAMPAIGN, TYPE_PROMO, ID_COMPANY, PROMO_NAME_ML)
select dateadd(week, -6, @d), dateadd(day, -1, @d), @d, @d, v.ID_PROMO, v.PROMO_NAME, dateadd(day, +1, @d), dateadd(day, +4, @d)
	 , N'PUSH', N'Активные, Новые', 4, null, (select MECHANICS from dbo.I_MECHANICS (nolock) where ID_MECHANICS = 7), 7, 1, null, null, N'CVM', 1, v.PROMO_NAME_ML
from (values
	  (101644, N'ДЦО Виноград Тайфи -11%', N'101644_ДЦО Виноград Тайфи 11')
	, (101645, N'ДЦО Апельсины -20%', N'101645_ДЦО Апельсины 20')
	, (101646, N'ДЦО Томаты черри Горячее сердце -47%', N'101646_ДЦО Томаты черри 47')
	, (101647, N'ДЦО Томаты Фламенко -25%', N'101647_ДЦО Томаты Фламенко 25')
	, (101648, N'ДЦО Картофель белорусский -14%', N'101648_ДЦО Картофель белорусский 14')
	, (101649, N'ДЦО Яблоки красные -15%', N'101649_ДЦО Яблоки красные 15')
	, (101650, N'ДЦО Салат Айсберг -11%', N'101650_ДЦО Салат Айсберг 11')
	, (101651, N'ДЦО Сыр Российский Брест-Литовск -10%', N'101651_ДЦО Сыр Брест Литовск 10')
	, (101652, N'ДЦО Салат в горшочке -10%', N'101652_ДЦО Салат в горшочке 10')
	, (101653, N'ДЦО Туалетная бумага Papia -11%', N'101653_ДЦО Туалетная бумага Papia 11')
	, (101654, N'ДЦО Майонез Московский провансаль -40% на второй', N'101654_ДЦО Майонез Провансаль второй 40')
	, (101655, N'ДЦО Яблоки Гренни Смит -15%', N'101655_ДЦО Яблоки Гренни Смит 15')
	, (101656, N'ДЦО Лук зелёный -11%', N'101656_ДЦО Лук зелёный 11')
	, (101657, N'ДЦО Хурма Бычье сердце -17%', N'101657_ДЦО Хурма Бычье сердце 17')
	, (101658, N'ДЦО Батончик Picnic Big -70% на второй', N'101658_ДЦО Батончик Picnic Big второй 70')
	, (101659, N'ДЦО Масло Из Вологды -9%', N'101659_ДЦО Масло Из Вологды 9')
	, (101660, N'ДЦО Kinder Сюрприз для девочек -70% на второй', N'101660_ДЦО Kinder девочки второй 70')
	, (101661, N'ДЦО Помело -34%', N'101661_ДЦО Помело 34')
	, (101662, N'ДЦО Масло подсолнечное Altero -17%', N'101662_ДЦО Масло подсолнечное Altero 17')
	, (101663, N'ДЦО Огурцы Круглое лето -12%', N'101663_ДЦО Огурцы Круглое лето 12')
	, (101664, N'ДЦО Конфеты Халва Рот Фронт -12%', N'101664_ДЦО Конфеты Халва Рот Фронт 12')
	, (101665, N'ДЦО Фарш Домашний Мясолюбов -30% на второй', N'101665_ДЦО Фарш Мясолюбов второй 30')
	, (101666, N'ДЦО Сосиски Сливочные Клинский -12%', N'101666_ДЦО Сосиски Сливочные Клинский 12')
	, (101667, N'ДЦО Шампиньоны -11%', N'101667_ДЦО Шампиньоны 11')
	, (101668, N'ДЦО Печенье Chocostix Яшкино -11%', N'101668_ДЦО Печенье Chocostix Яшкино 11')
	, (101669, N'ДЦО Сливки Хуторок -20% на второй', N'101669_ДЦО Сливки Хуторок второй 20')
	, (101670, N'ДЦО Укроп -11%', N'101670_ДЦО Укроп 11')
	, (101671, N'ДЦО Гранаты -21%', N'101671_ДЦО Гранаты 21')
	, (101672, N'ДЦО Салат Цезарь O!Life -12%', N'101672_ДЦО Салат Цезарь O Life 12')
	, (101673, N'ДЦО Майонез Mr.Ricco -70% на второй', N'101673_ДЦО Майонез Mr Ricco второй 70')
	, (101674, N'ДЦО Сырок А.Ростагрокомплекс -50% на второй', N'101674_ДЦО Сырок Ростагро второй 50')
	, (101675, N'ДЦО Туалетная бумага Yes''s Делюкс -10%', N'101675_ДЦО Бумага Yes s Делюкс 10')
	, (101676, N'ДЦО Хлебцы Коломенское ЦФО -17%', N'101676_ДЦО Хлебцы Коломенское ЦФО 17')
	, (101677, N'ДЦО Масло Брест-Литовск -13%', N'101677_ДЦО Масло Брест Литовск 13')
	, (101678, N'ДЦО Конфеты Батончики Рот Фронт -10%', N'101678_ДЦО Батончики Рот Фронт 10')
	, (101679, N'ДЦО Сервелат Стародворье -15%', N'101679_ДЦО Сервелат Стародворье 15')
	, (101680, N'ДЦО Зелень ассорти -11%', N'101680_ДЦО Зелень ассорти 11')
	, (101681, N'ДЦО Грейпфруты -15%', N'101681_ДЦО Грейпфруты 15')
	, (101682, N'ДЦО Печенье Посиделкино -9%', N'101682_ДЦО Печенье Посиделкино 9')
	, (101683, N'ДЦО Туалетная бумага Zemma -11%', N'101683_ДЦО Туалетная бумага Zemma 11')
	, (101684, N'ДЦО Капуста пекинская -16%', N'101684_ДЦО Капуста пекинская 16')
	, (101685, N'ДЦО Масло Экомилк -20%', N'101685_ДЦО Масло Экомилк 20')
	, (101686, N'ДЦО Пельмени Бульмени -16%', N'101686_ДЦО Пельмени Бульмени 16')
	, (101687, N'ДЦО Печенье Юбилейное -15%', N'101687_ДЦО Печенье Юбилейное 15')
	, (101688, N'ДЦО Салат Фриллис -14%', N'101688_ДЦО Салат Фриллис 14')
	, (101689, N'ДЦО Крабовые палочки Vici 200 г -23%', N'101689_ДЦО Крабовые палочки Vici 200 23')
	, (101690, N'ДЦО Туалетная бумага Фамилия -10%', N'101690_ДЦО Туалетная бумага Фамилия 10')
	, (101691, N'ДЦО Печенье Яшкино с вишней -28%', N'101691_ДЦО Печенье Яшкино с вишней 28')
	, (101692, N'ДЦО Крабовые палочки Vici Снежный краб -12%', N'101692_ДЦО Vici Снежный краб 12')
	, (101693, N'ДЦО Сельдь филе Мореслав -33%', N'101693_ДЦО Сельдь филе Мореслав 33')
	, (101694, N'ДЦО Молоко Домик в деревне ЦФО -18%', N'101694_ДЦО Молоко Домик в деревне ЦФО 18')
	, (101695, N'ДЦО Туалетная бумага Yes''s Яблоко -10%', N'101695_ДЦО Бумага Yes s Яблоко 10')
	, (101696, N'ДЦО Крабовые палочки Vici 500 г -23%', N'101696_ДЦО Крабовые палочки Vici 500 23')
	, (101697, N'ДЦО Сок Сады Придонья -21%', N'101697_ДЦО Сок Сады Придонья 21')
	, (101698, N'ДЦО Вафли Яшкино -70% на второй', N'101698_ДЦО Вафли Яшкино второй 70')
	, (101699, N'ДЦО Колбаса Молокуша -10%', N'101699_ДЦО Колбаса Молокуша 10')
	, (101700, N'ДЦО Фарш говяжий Мясолюбов -30% на второй', N'101700_ДЦО Фарш говяжий второй 30')
	, (101701, N'ДЦО Десерт 7 тайн вкуса -50% на второй', N'101701_ДЦО Десерт 7 тайн вкуса второй 50')
	, (101702, N'ДЦО Сметана Домик в деревне ЦФО -8%', N'101702_ДЦО Сметана Домик в деревне ЦФО 8')
	, (101703, N'ДЦО Сыр творожный Hochland -21%', N'101703_ДЦО Сыр творожный Hochland 21')
	, (101704, N'ДЦО Печенье Кухмастер -28%', N'101704_ДЦО Печенье Кухмастер 28')
	, (101705, N'ДЦО Хлебушки заварные -20%', N'101705_ДЦО Хлебушки заварные 20')
	, (101706, N'ДЦО Манго сушёное -48%', N'101706_ДЦО Манго сушёное 48')
	, (101707, N'ДЦО Kinder Сюрприз -70% на второй', N'101707_ДЦО Kinder Сюрприз второй 70')
	, (101708, N'ДЦО Семечки Джинн -20%', N'101708_ДЦО Семечки Джинн 20')
	) v (ID_PROMO, PROMO_NAME, PROMO_NAME_ML)
where not exists (select 1 from I_PROMO as p (nolock) where p.ID_PROMO = v.ID_PROMO and p.ID_COMPANY = 1)
GO


-- ==================================================================================
-- 2. СБОРКА СПИСКОВ 101644–101708
-- ==================================================================================

SET XACT_ABORT ON

-- защита: день акции прошёл — блок пропускается
if cast(getdate() as date) > '2026-12-02'
begin
	raiserror(N'DCO 02.12: promo day is over - lists skipped, file can be removed', 10, 1)
	return
end
-- защита: все 65 шапок в I_PROMO (раздел 1) и номер не занят чужой акцией (уникальности ID_PROMO в I_PROMO нет)
if (select count(distinct ID_PROMO) from I_PROMO (nolock) where ID_PROMO between 101644 and 101708 and ID_COMPANY = 1) < 65
	or exists (select 1 from I_PROMO (nolock) where ID_PROMO between 101644 and 101708 and ID_COMPANY = 1 and isnull(PROMO_NAME, N'') not like N'ДЦО %')
begin
	raiserror(N'DCO 02.12: headers 101644-101708 missing or number taken by another promo - nothing written', 16, 1)
	return
end

-- раздача на 02.12 (ru: cvm-api:/tmp/dco0212/assign.log) — эталон для сверки чтения и для защиты 80%
drop table if exists #ref
create table #ref (ID_PROMO int not null primary key, N_REF int not null)
insert into #ref (ID_PROMO, N_REF) values
	  (101644,  127098), (101645,  105797), (101646,  106566), (101647,   91770), (101648,   48439), (101649,   60595), (101650,   35059)
	, (101651,   31110), (101652,   29215), (101653,   28689), (101654,   25286), (101655,   31307), (101656,   21642), (101657,   32348)
	, (101658,   28908), (101659,   21605), (101660,   35982), (101661,   45782), (101662,   26549), (101663,   23702), (101664,   23177)
	, (101665,   14794), (101666,   20741), (101667,   16184), (101668,   15579), (101669,   16115), (101670,   16351), (101671,   34600)
	, (101672,   20625), (101673,   21172), (101674,   26317), (101675,   13239), (101676,   25957), (101677,   17526), (101678,   12999)
	, (101679,   19434), (101680,   14010), (101681,   21844), (101682,   10289), (101683,   12501), (101684,   18810), (101685,   21395)
	, (101686,   16520), (101687,   15694), (101688,   19884), (101689,   20578), (101690,   10842), (101691,   20936), (101692,   13320)
	, (101693,   23440), (101694,   20225), (101695,   10383), (101696,   21628), (101697,   18611), (101698,   20945), (101699,   11770)
	, (101700,   10263), (101701,   14444), (101702,    9911), (101703,   19971), (101704,   20359), (101705,   19643), (101706,   22330)
	, (101707,   18164), (101708,   17379)

-- акции, списки которых уже записаны, — пропускаются
drop table if exists #done
select r.ID_PROMO
into #done
from #ref r
where exists (select 1 from I_PROMO_OFFER o (nolock) where o.ID_PROMO = r.ID_PROMO)

if (select count(*) from #done) = 65
begin
	raiserror(N'DCO 02.12: all 65 lists already in I_PROMO_OFFER - skipped', 10, 1)
	return
end

declare @msg nvarchar(400)

-- проверок и ожиданий ночного задания нет (Елена 01.11.2026): список собирается сразу

-- раздача из базы списков портала (1 768 348 строк, клиент один раз)
drop table if exists #o
create table #o (ID_PROMO int not null, ID_CONTACT int not null, index cci_o clustered columnstore)

-- динамическим SQL: текст OPENQUERY — константа, ошибка связи падает здесь же, ничего не записано
exec sys.sp_executesql N'insert into #o (ID_PROMO, ID_CONTACT)
select id_promo, id_contact
from openquery(CVM_PORTAL, ''select id_promo, id_contact from lists.dco_20261202'')'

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
	set @msg = concat(N'DCO 02.12: read ', @n, N' rows from portal lists, expected ', @n_ref, N' distinct by 65 lists as in #ref - nothing written')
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
	set @msg = (select top 1 concat(N'DCO 02.12: list ', r.ID_PROMO, N' has ', isnull(x.N, 0), N' clients - less than 80%% of ', r.N_REF, N', nothing written')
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
	set @msg = concat(N'DCO 02.12: CG iteration ', @iter, N', accepted ', (select count(*) from #ok), N' of ', 65 - (select count(*) from #done))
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
		set @msg = concat(N'DCO 02.12: list ', @id, N' written by another run - skipped')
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


-- сводка по всем 65 акциям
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
			   where ID_PROMO between 101644 and 101708 and ID_COMPANY = 1 and ID_ORGANIZATION = 1
			   group by ID_PROMO) o
	on o.ID_PROMO = p.ID_PROMO
where p.ID_PROMO between 101644 and 101708 and p.ID_COMPANY = 1
order by p.ID_PROMO

-- КГ подобралась не у всех — ошибка, через 10 минут повтор только по оставшимся
if exists (select 1 from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok))
begin
	set @msg = concat(N'DCO 02.12: CG not found in ', @iter, N' iterations for ', (select count(*) from #ref r where r.ID_PROMO not in (select ID_PROMO from #done) and r.ID_PROMO not in (select ID_PROMO from #ok)), N' lists - will retry')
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
