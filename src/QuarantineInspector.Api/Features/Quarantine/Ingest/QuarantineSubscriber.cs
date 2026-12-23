using EdgeSchemaGuard.Contracts;
using EdgeSchemaGuard.Contracts.Mqtt;
using MQTTnet;
using MQTTnet.Protocol;

namespace QuarantineInspector.Api.Features.Quarantine.Ingest;

/// <summary>Keeps the pipeline-wired MQTT client connected and subscribed to quarantine records.</summary>
public sealed partial class QuarantineSubscriber(
    IMqttClient client,
    IConfiguration configuration,
    ILogger<QuarantineSubscriber> logger) : BackgroundService
{
    public const string ClientId = "quarantine-inspector";
    private static readonly TimeSpan HealthCheckInterval = TimeSpan.FromSeconds(1);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var options = MqttConnection.Options(configuration, ClientId);
        var subscribe = new MqttClientSubscribeOptionsBuilder()
            .WithTopicFilter(f => f.WithTopic(Topics.QuarantineRecordFilter).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce))
            .Build();

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (!client.IsConnected)
                {
                    try
                    {
                        await MqttConnection.ConnectWithRetryAsync(client, options, logger, stoppingToken);
                        await client.SubscribeAsync(subscribe, stoppingToken);
                        LogSubscribed(logger, Topics.QuarantineRecordFilter);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        LogSubscribeFailed(logger, ex);
                    }
                }

                await Task.Delay(HealthCheckInterval, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        if (client.IsConnected)
            await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Subscribed to {TopicFilter}")]
    private static partial void LogSubscribed(ILogger logger, string topicFilter);

    [LoggerMessage(Level = LogLevel.Warning, Message = "MQTT subscribe failed; will retry")]
    private static partial void LogSubscribeFailed(ILogger logger, Exception exception);
}
