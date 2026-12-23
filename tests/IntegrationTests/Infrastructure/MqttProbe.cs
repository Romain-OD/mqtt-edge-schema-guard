using System.Buffers;
using System.Collections.Concurrent;
using System.Text.Json;
using EdgeSchemaGuard.Contracts;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;

namespace IntegrationTests.Infrastructure;

public sealed record ReceivedMessage(string Topic, byte[] Payload)
{
    public QuarantineRecord ToQuarantineRecord() =>
        JsonSerializer.Deserialize<QuarantineRecord>(Payload, EdgeJson.Options)
        ?? throw new InvalidOperationException($"Null quarantine record on {Topic}.");
}

/// <summary>An MQTT v5 client connected to the broker under test that records everything it receives.</summary>
public sealed class MqttProbe : IAsyncDisposable
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(50);
    private readonly ConcurrentQueue<ReceivedMessage> _received = new();

    private MqttProbe(IMqttClient client)
    {
        Client = client;
        Client.ApplicationMessageReceivedAsync += e =>
        {
            _received.Enqueue(new ReceivedMessage(e.ApplicationMessage.Topic, e.ApplicationMessage.Payload.ToArray()));
            return Task.CompletedTask;
        };
    }

    public IMqttClient Client { get; }

    public static async Task<MqttProbe> ConnectAsync(int port, CancellationToken ct, params string[] topicFilters)
    {
        var client = new MqttClientFactory().CreateMqttClient();
        var probe = new MqttProbe(client);
        var options = new MqttClientOptionsBuilder()
            .WithTcpServer("localhost", port)
            .WithClientId($"it-probe-{Guid.NewGuid():N}")
            .WithProtocolVersion(MqttProtocolVersion.V500)
            .WithCleanSession()
            .Build();
        await client.ConnectAsync(options, ct);

        if (topicFilters.Length > 0)
        {
            var subscribe = new MqttClientSubscribeOptionsBuilder();
            foreach (var filter in topicFilters)
                subscribe.WithTopicFilter(f => f.WithTopic(filter).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce));
            await client.SubscribeAsync(subscribe.Build(), ct);
        }

        return probe;
    }

    public IReadOnlyList<ReceivedMessage> ReceivedOn(string topic) =>
        [.. _received.Where(m => m.Topic == topic)];

    public Task<MqttClientPublishResult> PublishAsync(string topic, byte[] payload, string? contentType, CancellationToken ct)
    {
        var builder = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce);
        if (contentType is not null)
            builder.WithContentType(contentType);
        return Client.PublishAsync(builder.Build(), ct);
    }

    public Task<MqttClientPublishResult> PublishReadingAsync(TelemetryReading reading, CancellationToken ct) =>
        PublishAsync(
            Topics.SensorTelemetry(reading.DeviceId),
            JsonSerializer.SerializeToUtf8Bytes(reading, EdgeJson.Options),
            Topics.TelemetryContentType,
            ct);

    /// <summary>Polls until a message on <paramref name="topic"/> matches, or throws when the deadline passes.</summary>
    public async Task<ReceivedMessage> WaitForAsync(string topic, Func<ReceivedMessage, bool> match, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            var hit = _received.FirstOrDefault(m => m.Topic == topic && match(m));
            if (hit is not null)
                return hit;
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException($"No matching message on '{topic}' within {timeout}.");
            await Task.Delay(PollInterval);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Client.IsConnected)
            await Client.DisconnectAsync();
        Client.Dispose();
    }
}
