     -- Casts are for stock OTP odbc. Remove them when odbcserver binds
     -- SQL_GUID and zero-size SQL_WVARCHAR (erlang/otp#12415).
     SELECT TOP(@count)
            dbo.Streams.IdOriginal As StreamId,
            dbo.Streams.MaxAge as MaxAge,
            dbo.Messages.StreamVersion,
            dbo.Messages.Position,
            CAST(dbo.Messages.Id AS varchar(36)) AS EventId,
            dbo.Messages.Created,
            dbo.Messages.Type,
            CAST(dbo.Messages.JsonMetadata AS ntext),
            CAST(dbo.Messages.JsonData AS ntext)
       FROM dbo.Messages
 INNER JOIN dbo.Streams
         ON dbo.Messages.StreamIdInternal = dbo.Streams.IdInternal
      WHERE dbo.Messages.Position >= @position
   ORDER BY dbo.Messages.Position;
