/* Prefetches the Json Data */

    DECLARE @streamIdInternal AS INT
    DECLARE @lastStreamVersion AS INT
    DECLARE @lastStreamPosition AS BIGINT
    DECLARE @maxAge AS INT
    DECLARE @maxCount AS INT
    DECLARE @position AS BIGINT

     SELECT @streamIdInternal = dbo.Streams.IdInternal,
            @lastStreamVersion = dbo.Streams.[Version],
            @lastStreamPosition = dbo.Streams.[Position],
            @maxAge = dbo.Streams.[MaxAge],
            @maxCount = dbo.Streams.[MaxCount]
       FROM dbo.Streams
      WHERE dbo.Streams.Id = @streamId

     SELECT @lastStreamVersion,
            @lastStreamPosition,
            @maxAge,
            @maxCount

     SELECT @position = dbo.Messages.Position
       FROM dbo.Messages 
      WHERE dbo.Messages.StreamIdInternal = @streamIdInternal AND dbo.Messages.StreamVersion = @streamVersion
    
    IF (@position IS NULL)
        BEGIN
            SELECT @position = MIN(dbo.Messages.Position)
              FROM dbo.Messages 
             WHERE dbo.Messages.StreamIdInternal = @streamIdInternal AND dbo.Messages.StreamVersion >= @streamVersion
        END

     -- Casts are for stock OTP odbc. Remove them when odbcserver binds
     -- SQL_GUID and zero-size SQL_WVARCHAR (erlang/otp#12415).
     SELECT TOP(@count)
            dbo.Messages.StreamVersion,
            dbo.Messages.Position,
            CAST(dbo.Messages.Id AS varchar(36)),
            dbo.Messages.Created,
            dbo.Messages.[Type],
            CAST(dbo.Messages.JsonMetadata AS ntext),
            CAST(dbo.Messages.JsonData AS ntext)
       FROM dbo.Messages
      WHERE dbo.Messages.StreamIdInternal = @streamIdInternal AND dbo.Messages.Position >= @position
   ORDER BY dbo.Messages.Position;
