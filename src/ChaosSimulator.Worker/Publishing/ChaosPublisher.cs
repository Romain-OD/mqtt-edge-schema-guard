using System.Diagnostics;
using System.Diagnostics.Metrics;
using ChaosSimulator.Worker.Traffic;
using EdgeSchemaGuard.Contracts.Mqtt;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;

namespace ChaosSimulator.Worker.Publishing;

/// <summary>
/// Publishes generated traffic at <see cref="ChaosOptions.MessagesPerSecond"/> over one MQTT v5 client,
/// reconnecting (and dropping the backlog) whenever the broker goes away.
/// </summary>
public sealed partial class ChaosPublisher(
    IOptions<ChaosOptions> options,
    IConfiguration configuration,
    IMeterFactory meterFactory,
    ILogger<ChaosPublisher> logger) : BackgroundService
{
    public const string MeterName = "EdgeSchemaGuard.Chaos";
    private const string ClientId = "chaos-simulator";
    private static readonly TimeSpan Tick = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan SummaryEvery = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan BatchTimeout = TimeSpan.FromSeconds(5);

    private readonly Counter<long> _published = meterFactory.Create(MeterName).CreateCounter<long>(
        "edge.chaos.published", unit: "{message}", description: "Messages published by the chaos simulator, by traffic kind.");

    private readonly long[] _windowCounts = new long[TrafficKinds.All.Length];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var rate = options.Value.MessagesPerSecond;
        var generator = new TelemetryGenerator(options.Value.Seed is { } seed ? new Random(seed) : new Random());
        var mqttOptions = MqttConnection.Options(configuration, ClientId);
        using var client = new MqttClientFactory().CreateMqttClient();
        using var timer = new PeriodicTimer(Tick);

        var clock = Stopwatch.StartNew();
        long scheduled = 0;
        var lastSummary = TimeSpan.Zero;

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                if (!client.IsConnected)
                {
                    await MqttConnection.ConnectWithRetryAsync(client, mqttOptions, logger, stoppingToken);
                    scheduled = (long)(clock.Elapsed.TotalSeconds * rate); // don't burst the outage backlog
                }

                var due = (long)(clock.Elapsed.TotalSeconds * rate) - scheduled;
                if (due <= 0)
                    continue;
                scheduled += due;

                await PublishBatchAsync(client, generator, (int)Math.Min(due, rate), stoppingToken);

                if (clock.Elapsed - lastSummary >= SummaryEvery)
                {
                    LogSummary(clock.Elapsed - lastSummary);
                    lastSummary = clock.Elapsed;
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async Task PublishBatchAsync(IMqttClient client, TelemetryGenerator generator, int count, CancellationToken stoppingToken)
    {
        using var batchCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        batchCts.CancelAfter(BatchTimeout);

        var now = DateTimeOffset.UtcNow;
        var publishes = new Task<bool>[count];
        for (var i = 0; i < count; i++)
            publishes[i] = PublishAsync(client, generator.Next(now), batchCts.Token, stoppingToken);

        var results = await Task.WhenAll(publishes);
        var failed = results.Count(ok => !ok);
        if (failed > 0)
            LogPublishFailed(failed, count, client.IsConnected);
    }

    // QoS 1 publishes are started concurrently per batch so PUBACK round-trips don't cap the rate.
    private async Task<bool> PublishAsync(IMqttClient client, ChaosMessage message, CancellationToken batchToken, CancellationToken stoppingToken)
    {
        var builder = new MqttApplicationMessageBuilder()
            .WithTopic(message.Topic)
            .WithPayload(message.Payload)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce);
        if (message.ContentType is not null)
            builder.WithContentType(message.ContentType);

        try
        {
            await client.PublishAsync(builder.Build(), batchToken);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested && ex is not OutOfMemoryException)
        {
            return false;
        }

        _published.Add(1, new KeyValuePair<string, object?>("kind", message.Kind.Tag()));
        Interlocked.Increment(ref _windowCounts[(int)message.Kind]);
        return true;
    }

    private void LogSummary(TimeSpan window)
    {
        var counts = new long[_windowCounts.Length];
        for (var i = 0; i < counts.Length; i++)
            counts[i] = Interlocked.Exchange(ref _windowCounts[i], 0);

        var total = counts.Sum();
        LogPublished(total, window.TotalSeconds, total / window.TotalSeconds,
            counts[(int)TrafficKind.Valid], counts[(int)TrafficKind.MalformedJson], counts[(int)TrafficKind.MissingField],
            counts[(int)TrafficKind.MissingHeader], counts[(int)TrafficKind.OutOfRange]);
    }

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Published {Total} messages in {WindowSeconds:F0}s ({Rate:F1}/s): valid={Valid} malformed_json={MalformedJson} missing_field={MissingField} missing_header={MissingHeader} out_of_range={OutOfRange}")]
    private partial void LogPublished(long total, double windowSeconds, double rate, long valid, long malformedJson, long missingField, long missingHeader, long outOfRange);

    [LoggerMessage(Level = LogLevel.Warning, Message = "{Failed}/{Count} publishes failed in batch (connected: {Connected})")]
    private partial void LogPublishFailed(int failed, int count, bool connected);
}
