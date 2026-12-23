using EdgeSchemaGuard.Contracts;
using EdgeSchemaGuard.Contracts.Mqtt;
using MQTTnet;
using MQTTnet.Protocol;

namespace TelemetryProcessor.Worker.Ingestion;

/// <summary>
/// Owns the MQTT connection lifecycle: connect, subscribe, and reconnect + resubscribe after every
/// drop (clean session, so subscriptions don't survive). Messages flow into the validation pipeline
/// through the handler wired by <c>AddMqttNetMessageValidation</c>.
/// </summary>
public sealed partial class MqttSubscriptionService(
    IMqttClient client,
    IConfiguration configuration,
    ILogger<MqttSubscriptionService> logger) : BackgroundService
{
    public const string ClientId = "telemetry-processor";

    private TaskCompletionSource _disconnected = NewSignal();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var options = MqttConnection.Options(configuration, ClientId);
        var subscribe = new MqttClientSubscribeOptionsBuilder()
            .WithTopicFilter(f => f.WithTopic(Topics.SensorTelemetryFilter).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce))
            .Build();

        client.DisconnectedAsync += OnDisconnectedAsync;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                Volatile.Write(ref _disconnected, NewSignal());
                await MqttConnection.ConnectWithRetryAsync(client, options, logger, stoppingToken);

                try
                {
                    await client.SubscribeAsync(subscribe, stoppingToken);
                    LogSubscribed(logger, Topics.SensorTelemetryFilter);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    LogSubscribeFailed(logger, ex);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                    continue;
                }

                await Volatile.Read(ref _disconnected).Task.WaitAsync(stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            client.DisconnectedAsync -= OnDisconnectedAsync;
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        if (client.IsConnected)
        {
            await client.DisconnectAsync(new MqttClientDisconnectOptionsBuilder().WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection).Build(), cancellationToken);
        }
    }

    private Task OnDisconnectedAsync(MqttClientDisconnectedEventArgs e)
    {
        // Failed connect attempts also raise this event; ConnectWithRetryAsync handles those.
        if (e.ClientWasConnected)
        {
            LogDisconnected(logger, e.Reason);
            Volatile.Read(ref _disconnected).TrySetResult();
        }
        return Task.CompletedTask;
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    [LoggerMessage(Level = LogLevel.Information, Message = "Subscribed to {TopicFilter}")]
    private static partial void LogSubscribed(ILogger logger, string topicFilter);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Subscribe failed; reconnecting")]
    private static partial void LogSubscribeFailed(ILogger logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Disconnected from MQTT broker ({Reason}); reconnecting")]
    private static partial void LogDisconnected(ILogger logger, MqttClientDisconnectReason reason);
}
