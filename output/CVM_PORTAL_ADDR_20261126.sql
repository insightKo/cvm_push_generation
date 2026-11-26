-- CVM_PORTAL → новый адрес базы списков портала 84.252.132.6 (26.11.2026).
--
-- Сервер портала (ru, mci-portal) 25.11.2026 сменил публичный адрес: 84.252.133.154 → 84.252.132.6. Адрес записан в строке
-- подключения связанного сервера CVM_PORTAL, поэтому связанный сервер пересоздаётся с тем же именем и прежними настройками
-- (как CVM_PORTAL_SETUP.sql 19.10.2026): MSDASQL, драйвер PostgreSQL Unicode(x64), порт 15432, TLS, вход mci для всех логинов,
-- rpc out, без распределённой транзакции, query timeout 3600. Задание «MCI List to ML» и процедура CVM_PORTAL_LISTS_LOAD
-- правок не требуют — имя то же.
--
-- Порядок:
--   0. CVM_PORTAL уже читает базу списков — ничего не меняется (повторный запуск безопасен);
--   1. временный связанный сервер CVM_PORTAL_NEW на новый адрес и проверка чтения базы списков; не прочиталось —
--      временный удаляется, CVM_PORTAL не трогается, ошибка (раннер обменника повторит через 10 минут);
--   2. CVM_PORTAL пересоздаётся на новый адрес, временный удаляется, проверка чтения.
-- Пароль пользователя mci подставляется при выкладке в обменник (в репозитории — заглушка); после выполнения файл удаляется
-- из done. Пароль и строка подключения не печатаются.

SET ANSI_NULLS ON;
SET ANSI_WARNINGS ON;
SET QUOTED_IDENTIFIER ON;
SET NOCOUNT ON;
GO
USE master;
GO
DECLARE @password nvarchar(128) = N'ВСТАВЬТЕ_ПАРОЛЬ';
DECLARE @provstr nvarchar(4000) = N'Driver={PostgreSQL Unicode(x64)};Server=84.252.132.6;Port=15432;Database=cvm_lists;SSLmode=require;UseDeclareFetch=1;Fetch=10000;pqopt={channel_binding=require}';
DECLARE @n int, @msg nvarchar(2048);

IF @password = N'ВСТАВЬТЕ_ПАРОЛЬ' OR @password = N''
BEGIN
    RAISERROR(N'CVM_PORTAL: password not substituted - nothing changed', 16, 1);
    RETURN;
END;

-- 0. CVM_PORTAL уже на новом адресе с прежними настройками и читает базу списков — ничего не меняется
IF EXISTS (SELECT 1 FROM sys.servers s
           WHERE s.name = N'CVM_PORTAL' AND s.provider_string = @provstr AND s.is_rpc_out_enabled = 1
             AND s.is_remote_proc_transaction_promotion_enabled = 0 AND s.query_timeout = 3600
             AND EXISTS (SELECT 1 FROM sys.linked_logins l WHERE l.server_id = s.server_id AND l.local_principal_id = 0
                                                            AND l.uses_self_credential = 0 AND l.remote_name = N'mci'))
BEGIN
    BEGIN TRY
        EXEC sys.sp_executesql
             N'SELECT @n = n FROM OPENQUERY(CVM_PORTAL, ''select count(*)::int as n from lists.mci_promo'')',
             N'@n int OUTPUT', @n = @n OUTPUT;
        RAISERROR(N'CVM_PORTAL: already reads the lists base (new lists %d) - nothing changed', 10, 1, @n);
        RETURN;
    END TRY
    BEGIN CATCH
        PRINT CONCAT(N'CVM_PORTAL now: ', ERROR_MESSAGE());
    END CATCH;
END;

-- 1. временный связанный сервер на новый адрес и проверка чтения
IF EXISTS (SELECT 1 FROM sys.servers WHERE name = N'CVM_PORTAL_NEW')
    EXEC master.dbo.sp_dropserver @server = N'CVM_PORTAL_NEW', @droplogins = 'droplogins';
EXEC master.dbo.sp_addlinkedserver
     @server = N'CVM_PORTAL_NEW', @srvproduct = N'PostgreSQL', @provider = N'MSDASQL', @provstr = @provstr;
EXEC master.dbo.sp_addlinkedsrvlogin
     @rmtsrvname = N'CVM_PORTAL_NEW', @useself = N'False', @locallogin = NULL, @rmtuser = N'mci', @rmtpassword = @password;
BEGIN TRY
    EXEC sys.sp_executesql
         N'SELECT @n = n FROM OPENQUERY(CVM_PORTAL_NEW, ''select count(*)::int as n from lists.mci_promo'')',
         N'@n int OUTPUT', @n = @n OUTPUT;
    PRINT CONCAT(N'CVM_PORTAL_NEW: reads the lists base at 84.252.132.6, new lists ', @n);
END TRY
BEGIN CATCH
    SET @msg = CONCAT(N'CVM_PORTAL_NEW: no connection to 84.252.132.6 - CVM_PORTAL not changed: ', ERROR_MESSAGE());
    IF EXISTS (SELECT 1 FROM sys.servers WHERE name = N'CVM_PORTAL_NEW')
        EXEC master.dbo.sp_dropserver @server = N'CVM_PORTAL_NEW', @droplogins = 'droplogins';
    RAISERROR(N'%s', 16, 1, @msg);
    RETURN;
END CATCH;

-- 2. CVM_PORTAL на новый адрес (прежние настройки), временный удаляется
IF EXISTS (SELECT 1 FROM sys.servers WHERE name = N'CVM_PORTAL')
    EXEC master.dbo.sp_dropserver @server = N'CVM_PORTAL', @droplogins = 'droplogins';
EXEC master.dbo.sp_addlinkedserver
     @server = N'CVM_PORTAL', @srvproduct = N'PostgreSQL', @provider = N'MSDASQL', @provstr = @provstr;
EXEC master.dbo.sp_addlinkedsrvlogin
     @rmtsrvname = N'CVM_PORTAL', @useself = N'False', @locallogin = NULL, @rmtuser = N'mci', @rmtpassword = @password;
EXEC master.dbo.sp_serveroption N'CVM_PORTAL', N'rpc out', N'true';                              -- отметка «загружен»
EXEC master.dbo.sp_serveroption N'CVM_PORTAL', N'remote proc transaction promotion', N'false';   -- без распределённой транзакции
EXEC master.dbo.sp_serveroption N'CVM_PORTAL', N'query timeout', N'3600';                       -- список в 10 млн строк — минуты
EXEC master.dbo.sp_dropserver @server = N'CVM_PORTAL_NEW', @droplogins = 'droplogins';

IF NOT EXISTS (SELECT 1 FROM sys.servers s
               WHERE s.name = N'CVM_PORTAL' AND s.provider_string = @provstr AND s.is_rpc_out_enabled = 1
                 AND s.is_remote_proc_transaction_promotion_enabled = 0 AND s.query_timeout = 3600
                 AND EXISTS (SELECT 1 FROM sys.linked_logins l WHERE l.server_id = s.server_id AND l.local_principal_id = 0
                                                                AND l.uses_self_credential = 0 AND l.remote_name = N'mci'))
BEGIN
    RAISERROR(N'CVM_PORTAL: address, login or options not set after recreate - will retry', 16, 1);
    RETURN;
END;

BEGIN TRY
    EXEC sys.sp_executesql
         N'SELECT @n = n FROM OPENQUERY(CVM_PORTAL, ''select count(*)::int as n from lists.mci_promo'')',
         N'@n int OUTPUT', @n = @n OUTPUT;
    PRINT CONCAT(N'CVM_PORTAL: recreated on 84.252.132.6, reads the lists base, new lists ', @n);
END TRY
BEGIN CATCH
    SET @msg = CONCAT(N'CVM_PORTAL: recreated on 84.252.132.6 but does not read the lists base: ', ERROR_MESSAGE());
    RAISERROR(N'%s', 16, 1, @msg);
    RETURN;
END CATCH;

SELECT name, product, provider, is_rpc_out_enabled, is_remote_proc_transaction_promotion_enabled, query_timeout, modify_date
FROM sys.servers WHERE name IN (N'CVM_PORTAL', N'CVM_PORTAL_NEW');
GO
