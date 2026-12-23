using System.Text;
using System.Text.Json;
using EdgeSchemaGuard.Contracts;
using MessageValidation;
using MQTTnet;
using MQTTnet.Protocol;

namespace TelemetryProcessor.Worker.Quarantine;

/// <summary>Publishes every rejected reading to <c>quarantine/{deviceId}/errors</c>.</summary>
public sealed partial class QuarantineDeadLetterHandler(
    IMqttClient client,
    TimeProvider timeProvider,
    ILogger<QuarantineDeadLetterHandler> logger) : IDeadLetterHandler
{
    private const int MaxRawPayloadChars = 2048;

    public async Task HandleAsync(DeadLetterContext context, CancellationToken ct)
    {
        var source = context.OriginalContext.Source;
        // Not context.Destination (prefix + source, e.g. "$dead-letter/sensors/x/telemetry"):
        // the quarantine contract is keyed by device id and shared with the broker stage.
        var deviceId = Topics.DeviceIdFromTopic(source);

        var record = new QuarantineRecord(
            deviceId,
            source,
            QuarantineStages.Processor,
            context.ValidationResult.Errors,
            Truncate(Encoding.UTF8.GetString(context.OriginalContext.RawPayload)),
            timeProvider.GetUtcNow());

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(Topics.Quarantine(deviceId))
            .WithPayload(JsonSerializer.SerializeToUtf8Bytes(record, EdgeJson.Options))
            .WithContentType("application/json")
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();

        try
        {
            await client.PublishAsync(message, ct);
        }
        catch (Exception ex) when (ex is MQTTnet.Exceptions.MqttCommunicationException or MQTTnet.Exceptions.MqttClientNotConnectedException)
        {
            // Broker went away mid-message; the reading is already counted as dead-lettered.
            LogQuarantinePublishFailed(logger, ex, source);
        }
    }

    private static string Truncate(string raw) =>
        raw.Length <= MaxRawPayloadChars ? raw : raw[..MaxRawPayloadChars] + "…";

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not publish quarantine record for {Source}")]
    private static partial void LogQuarantinePublishFailed(ILogger logger, Exception exception, string source);
}
