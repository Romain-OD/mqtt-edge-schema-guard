using System.Text;
using EdgeBroker.Host.Broker;
using EdgeSchemaGuard.Contracts;
using MessageValidation;

namespace EdgeBroker.Host.SchemaGuard;

/// <summary>Blocks delivery of a rejected publish and quarantines it. Must never throw (it runs inside the publish interceptor).</summary>
public sealed partial class BrokerRejectionHandler(
    RejectionGate gate,
    QuarantineOutbox outbox,
    BrokerMetrics metrics,
    TimeProvider timeProvider,
    ILogger<BrokerRejectionHandler> logger) : IValidationFailureHandler
{
    private const int MaxRawPayloadBytes = 2048;
    private const int MaxReasonStringLength = 128;

    public Task HandleAsync(MessageValidationResult result, MessageContext context, CancellationToken ct)
    {
        var clientId = context.Metadata.TryGetValue("mqtt.clientId", out var value) ? value as string : null;
        if (clientId is not null)
            gate.Reject(clientId, ReasonString(result.Errors));

        var reason = Classify(result.Errors);
        var deviceId = Topics.DeviceIdFromTopic(context.Source);
        metrics.Rejected(reason);
        LogRejected(logger, context.Source, clientId ?? "(none)", reason, result.Errors.Count);

        outbox.Enqueue(new QuarantineRecord(
            deviceId,
            context.Source,
            QuarantineStages.Broker,
            result.Errors,
            Truncate(context.RawPayload),
            timeProvider.GetUtcNow()));

        return Task.CompletedTask;
    }

    private static string Classify(IReadOnlyList<MessageValidationError> errors)
    {
        if (errors.Any(e => e.PropertyName.StartsWith("$header", StringComparison.Ordinal)))
            return "header";
        if (errors.Any(e => e.PropertyName == "$payload"))
            return "malformed";
        return "schema";
    }

    private static string ReasonString(IReadOnlyList<MessageValidationError> errors)
    {
        if (errors.Count == 0)
            return "Rejected by schema guard.";

        var first = $"{errors[0].PropertyName}: {errors[0].ErrorMessage}";
        return first.Length <= MaxReasonStringLength ? first : first[..MaxReasonStringLength];
    }

    private static string Truncate(byte[] payload) =>
        Encoding.UTF8.GetString(payload, 0, Math.Min(payload.Length, MaxRawPayloadBytes));

    [LoggerMessage(Level = LogLevel.Debug, Message = "Rejected publish on {Topic} from {ClientId} ({Reason}, {ErrorCount} errors)")]
    private static partial void LogRejected(ILogger logger, string topic, string clientId, string reason, int errorCount);
}
