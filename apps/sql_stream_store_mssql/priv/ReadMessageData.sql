    DECLARE @streamIdInternal AS INT

     SELECT @streamIdInternal = dbo.Streams.IdInternal
       FROM dbo.Streams
      WHERE dbo.Streams.Id = @streamId

     -- ntext, not NVARCHAR(max): stock OTP odbc mis-reads the latter.
     -- Remove the cast when odbcserver binds zero-size SQL_WVARCHAR
     -- (erlang/otp#12415).
     SELECT CAST(dbo.Messages.JsonData AS ntext)
       FROM dbo.Messages
      WHERE dbo.Messages.StreamIdInternal = @streamIdInternal AND dbo.Messages.StreamVersion = @streamVersion;
