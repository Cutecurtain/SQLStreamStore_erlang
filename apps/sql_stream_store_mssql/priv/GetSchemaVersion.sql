IF OBJECT_ID('dbo.Streams', 'U') IS NULL
BEGIN
    SELECT 'version' as name, '0' as value
    RETURN
END

-- value is sql_variant. Stock OTP odbc rejects that type. nvarchar is one it reads.
-- Remove this cast when odbcserver binds SQL_SS_VARIANT (erlang/otp#12415).
SELECT name, CAST(value AS nvarchar(4000)) AS value
FROM fn_listextendedproperty (NULL, 'schema', 'dbo', 'table', default, NULL, NULL);
