using System.Text.Json;
using EdgeSchemaGuard.Contracts;
using MessageValidation;
using MessageValidation.MqttNet;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;

namespace EdgeBroker.Host.Broker;

/// <summary>Owns the embedded MQTT broker lifetime and drains the quarantine outbox into it.</summary>
public sealed partial class BrokerService(
    MqttServer server,
    IMessageValidationPipeline pipeline,
    RejectionGate gate,
    QuarantineOutbox outbox,
    BrokerMetrics metrics,
    IOptions<BrokerOptions> options,
    ILogger<BrokerService> logger) : BackgroundService
{
    public const string SenderClientId = "edge-broker";

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        server.UseMessageValidation(pipeline);

        // ponytail: relies on MQTTnet 5.1 running InterceptingPublishAsync handlers sequentially in
        // registration order and intercepting one publish at a time per client (verified by spike), so
        // the verdict the pipeline just stored for e.ClientId belongs to this very publish. Upgrade path:
        // have MessageValidation.MqttNet surface the event args (or set ProcessPublish itself) and drop the gate.
        server.InterceptingPublishAsync += e =>
        {
            if (gate.TryConsume(e.ClientId, out var reason))
            {
                e.ProcessPublish = false;
                // MQTT v5 publishers see the rejection in the PUBACK (QoS 1) instead of a silent drop.
                e.Response.ReasonCode = MqttPubAckReasonCode.PayloadFormatInvalid;
                e.Response.ReasonString = reason;
            }
            return Task.CompletedTask;
        };

        server.ClientConnectedAsync += _ =>
        {
            metrics.ClientConnected();
            return Task.CompletedTask;
        };
        server.ClientDisconnectedAsync += e =>
        {
            metrics.ClientDisconnected();
            gate.Forget(e.ClientId);
            return Task.CompletedTask;
        };

        await server.StartAsync();
        LogStarted(logger, options.Value.Port);

        await base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await foreach (var record in outbox.ReadAllAsync(stoppingToken))
                await PublishQuarantineAsync(record, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        await server.StopAsync();
        LogStopped(logger);
    }

    private async Task PublishQuarantineAsync(QuarantineRecord record, CancellationToken ct)
    {
        var message = new MqttApplicationMessageBuilder()
            .WithTopic(Topics.Quarantine(record.DeviceId))
            .WithPayload(JsonSerializer.SerializeToUtf8Bytes(record, EdgeJson.Options))
            .WithContentType(Topics.TelemetryContentType)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();

        try
        {
            await server.InjectApplicationMessage(new InjectedMqttApplicationMessage(message) { SenderClientId = SenderClientId }, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogQuarantinePublishFailed(logger, ex, record.DeviceId);
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "MQTT broker listening on port {Port}")]
    private static partial void LogStarted(ILogger logger, int port);

    [LoggerMessage(Level = LogLevel.Information, Message = "MQTT broker stopped")]
    private static partial void LogStopped(ILogger logger);

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to publish quarantine record for device {DeviceId}")]
    private static partial void LogQuarantinePublishFailed(ILogger logger, Exception exception, string deviceId);
}
