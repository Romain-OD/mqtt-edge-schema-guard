using EdgeSchemaGuard.Contracts;
using MessageValidation;
using Microsoft.Data.Sqlite;

namespace TelemetryProcessor.Worker.Persistence;

/// <summary>Only invoked for readings that passed validation.</summary>
public sealed partial class TelemetryReadingHandler(
    TelemetryStore store,
    TimeProvider timeProvider,
    ILogger<TelemetryReadingHandler> logger) : IMessageHandler<TelemetryReading>
{
    public async Task HandleAsync(TelemetryReading message, MessageContext context, CancellationToken ct)
    {
        try
        {
            await store.InsertAsync(message, timeProvider.GetUtcNow(), ct);
        }
        catch (SqliteException ex)
        {
            // MQTTnet swallows handler exceptions silently (the consumer survives), so surface the loss here.
            LogPersistFailed(logger, ex, message.DeviceId);
            throw;
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to persist reading from {DeviceId}")]
    private static partial void LogPersistFailed(ILogger logger, Exception exception, string deviceId);
}
