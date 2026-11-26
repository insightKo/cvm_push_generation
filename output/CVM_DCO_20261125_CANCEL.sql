-- ДЦО 25.11.2026 не запускается (Елена 26.11.2026): шапки акций 101644–101691 убираются из I_PROMO.
--
-- Скрипт CVM_DCO_20261125 25.11 завёл 48 шапок, списки не собрал (связанный сервер CVM_PORTAL не подключался), 26.11 в 00:00
-- пропустился по защите «день акции прошёл». I_PROMO_OFFER по этим номерам пуст, в Manzana и Campaign ничего не уходило.
-- Номера 101644–101691 освобождаются.
--
-- Защита: удаляется, только если по номерам 101644–101691 ровно 48 строк I_PROMO, все — компании 1, ДЦО со стартом и финишем
-- 25.11.2026, и ни у одного номера нет строк в I_PROMO_OFFER; иначе ошибка и ничего не удаляется.
-- Повторный запуск: строк уже нет — пропуск.

SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
SET NOCOUNT ON;
SET XACT_ABORT ON;
GO
USE mci_model;
GO
declare @n int, @dco int, @msg nvarchar(400);

select @n = count(*)
     , @dco = sum(case when ID_COMPANY = 1 and PROMO_NAME like N'ДЦО %' and START_DATE = '2026-11-25' and FINISH_DATE = '2026-11-25' then 1 else 0 end)
from dbo.I_PROMO (nolock)
where ID_PROMO between 101644 and 101691;

if @n = 0
begin
	raiserror(N'DCO 25.11 cancel: headers 101644-101691 already removed - nothing to do', 10, 1);
	return;
end;

if exists (select 1 from dbo.I_PROMO_OFFER (nolock) where ID_PROMO between 101644 and 101691)
begin
	raiserror(N'DCO 25.11 cancel: I_PROMO_OFFER has rows for 101644-101691 - nothing deleted', 16, 1);
	return;
end;

if @n <> 48 or @dco <> 48 or (select count(distinct ID_PROMO) from dbo.I_PROMO (nolock) where ID_PROMO between 101644 and 101691) <> 48
begin
	set @msg = concat(N'DCO 25.11 cancel: expected 48 DCO headers 25.11, found rows ', @n, N', DCO ', @dco, N' - nothing deleted');
	raiserror(N'%s', 16, 1, @msg);
	return;
end;

begin tran;
	delete from dbo.I_PROMO
	where ID_PROMO between 101644 and 101691
	  and ID_COMPANY = 1
	  and PROMO_NAME like N'ДЦО %'
	  and START_DATE = '2026-11-25'
	  and FINISH_DATE = '2026-11-25';
	if @@rowcount <> 48
	begin
		rollback;
		raiserror(N'DCO 25.11 cancel: delete touched not 48 rows - rolled back', 16, 1);
		return;
	end;
	if exists (select 1 from dbo.I_PROMO_OFFER (nolock) where ID_PROMO between 101644 and 101691)
	begin
		rollback;
		raiserror(N'DCO 25.11 cancel: I_PROMO_OFFER got rows for 101644-101691 - rolled back', 16, 1);
		return;
	end;
commit;

raiserror(N'DCO 25.11 cancel: 48 headers 101644-101691 removed from I_PROMO', 10, 1);
GO
