using System.Net.Http.Json;
using System.Text;
using EdgeSchemaGuard.Contracts;
using IntegrationTests.Infrastructure;
using MQTTnet;

namespace IntegrationTests;

[Collection(EdgeAppCollection.Name)]
public sealed class SchemaGuardPipelineTests(EdgeAppFixture fixture)
{
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan QuietPeriod = TimeSpan.FromSeconds(2);

    [Fact]
    public async Task Broker_rejects_malformed_json_and_quarantines_it_without_delivering()
    {
        var deviceId = EdgeAppFixture.NewDeviceId();
        await using var probe = await fixture.ConnectAsync(Topics.SensorTelemetry(deviceId), Topics.Quarantine(deviceId));

        var result = await probe.PublishAsync(
            Topics.SensorTelemetry(deviceId), "{not json"u8.ToArray(), Topics.TelemetryContentType, CancellationToken.None);

        Assert.Equal(MqttClientPublishReasonCode.PayloadFormatInvalid, result.ReasonCode);
        Assert.StartsWith("$payload", result.ReasonString, StringComparison.Ordinal);

        var record = (await probe.WaitForAsync(Topics.Quarantine(deviceId), _ => true, DeliveryTimeout)).ToQuarantineRecord();
        Assert.Equal(QuarantineStages.Broker, record.Stage);
        Assert.Equal(deviceId, record.DeviceId);
        Assert.Equal("{not json", record.RawPayload);
        Assert.Contains(record.Errors, e => e.PropertyName == "$payload");

        await Task.Delay(QuietPeriod);
        Assert.Empty(probe.ReceivedOn(Topics.SensorTelemetry(deviceId)));
        Assert.True(probe.Client.IsConnected, "Publisher must stay connected after a rejected publish.");
    }

    [Fact]
    public async Task Broker_rejects_valid_json_without_content_type_header()
    {
        var deviceId = EdgeAppFixture.NewDeviceId();
        await using var probe = await fixture.ConnectAsync(Topics.SensorTelemetry(deviceId), Topics.Quarantine(deviceId));

        var payload = System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(EdgeAppFixture.ValidReading(deviceId), EdgeJson.Options);
        var result = await probe.PublishAsync(Topics.SensorTelemetry(deviceId), payload, contentType: null, CancellationToken.None);

        Assert.Equal(MqttClientPublishReasonCode.PayloadFormatInvalid, result.ReasonCode);

        var record = (await probe.WaitForAsync(Topics.Quarantine(deviceId), _ => true, DeliveryTimeout)).ToQuarantineRecord();
        Assert.Equal(QuarantineStages.Broker, record.Stage);
        Assert.Contains(record.Errors, e => e.PropertyName == "$header.content-type");

        await Task.Delay(QuietPeriod);
        Assert.Empty(probe.ReceivedOn(Topics.SensorTelemetry(deviceId)));
    }

    [Fact]
    public async Task Valid_reading_is_delivered_and_not_quarantined()
    {
        var deviceId = EdgeAppFixture.NewDeviceId();
        await using var probe = await fixture.ConnectAsync(Topics.SensorTelemetry(deviceId), Topics.Quarantine(deviceId));

        var result = await probe.PublishReadingAsync(EdgeAppFixture.ValidReading(deviceId), CancellationToken.None);

        Assert.Equal(MqttClientPublishReasonCode.Success, result.ReasonCode);
        var delivered = await probe.WaitForAsync(Topics.SensorTelemetry(deviceId), _ => true, DeliveryTimeout);
        var reading = System.Text.Json.JsonSerializer.Deserialize<TelemetryReading>(delivered.Payload, EdgeJson.Options);
        Assert.Equal(deviceId, reading?.DeviceId);

        // Long enough for the processor to have dead-lettered it if it were going to.
        await Task.Delay(QuietPeriod);
        Assert.Empty(probe.ReceivedOn(Topics.Quarantine(deviceId)));
    }

    [Fact]
    public async Task Out_of_range_reading_passes_the_broker_and_is_quarantined_by_the_processor()
    {
        var deviceId = EdgeAppFixture.NewDeviceId();
        await using var probe = await fixture.ConnectAsync(Topics.SensorTelemetry(deviceId), Topics.Quarantine(deviceId));

        var result = await probe.PublishReadingAsync(EdgeAppFixture.ValidReading(deviceId) with { TemperatureC = 412.7 }, CancellationToken.None);

        Assert.Equal(MqttClientPublishReasonCode.Success, result.ReasonCode);
        await probe.WaitForAsync(Topics.SensorTelemetry(deviceId), _ => true, DeliveryTimeout);

        var record = (await probe.WaitForAsync(Topics.Quarantine(deviceId), _ => true, DeliveryTimeout)).ToQuarantineRecord();
        Assert.Equal(QuarantineStages.Processor, record.Stage);
        Assert.Contains(record.Errors, e => e.PropertyName == nameof(TelemetryReading.TemperatureC));

        var stored = await PollInspectorForDeviceAsync(deviceId);
        Assert.Contains(stored, r => r.Stage == QuarantineStages.Processor
            && r.Errors.Any(e => e.PropertyName == nameof(TelemetryReading.TemperatureC)));
    }

    [Fact]
    public async Task Poison_pill_flood_is_absorbed_and_the_processor_keeps_consuming()
    {
        const int FloodSize = 1_000;
        var poisonDevice = EdgeAppFixture.NewDeviceId();
        var canaryDevice = EdgeAppFixture.NewDeviceId();
        await using var flooder = await fixture.ConnectAsync();
        await using var probe = await fixture.ConnectAsync(Topics.Quarantine(canaryDevice));

        var poison = Encoding.UTF8.GetBytes("{\"deviceId\": \"" + poisonDevice + "\", \"temperatureC\": \"hot\"");
        var results = await Task.WhenAll(Enumerable.Range(0, FloodSize).Select(_ =>
            flooder.PublishAsync(Topics.SensorTelemetry(poisonDevice), poison, Topics.TelemetryContentType, CancellationToken.None)));

        Assert.All(results, r => Assert.Equal(MqttClientPublishReasonCode.PayloadFormatInvalid, r.ReasonCode));
        Assert.True(flooder.Client.IsConnected, "Flood publisher must stay connected.");

        var canaryResult = await probe.PublishReadingAsync(EdgeAppFixture.ValidReading(canaryDevice) with { BatteryV = 9.9 }, CancellationToken.None);
        Assert.Equal(MqttClientPublishReasonCode.Success, canaryResult.ReasonCode);

        var record = (await probe.WaitForAsync(Topics.Quarantine(canaryDevice), _ => true, DeliveryTimeout)).ToQuarantineRecord();
        Assert.Equal(QuarantineStages.Processor, record.Stage);
        Assert.Contains(record.Errors, e => e.PropertyName == nameof(TelemetryReading.BatteryV));

        // Per-device totals are counted on ingest (not limited by the ring buffer), so the poison device's
        // count isolates our flood from the chaos simulator's background rejections.
        var poisonCount = await PollUntilAsync(
            async () =>
            {
                var stats = await fixture.Inspector.GetFromJsonAsync<StatsDto>("/api/quarantine/stats");
                return stats?.TopDevices.FirstOrDefault(d => d.DeviceId == poisonDevice)?.Count ?? 0;
            },
            count => count >= FloodSize);
        Assert.Equal(FloodSize, poisonCount);
    }

    private async Task<QuarantineRecord[]> PollInspectorForDeviceAsync(string deviceId)
    {
        return await PollUntilAsync(
            async () =>
            {
                using var response = await fixture.Inspector.GetAsync(new Uri($"/api/quarantine/{deviceId}", UriKind.Relative));
                return response.IsSuccessStatusCode
                    ? await response.Content.ReadFromJsonAsync<QuarantineRecord[]>(EdgeJson.Options) ?? []
                    : [];
            },
            records => records.Length > 0);
    }

    private static async Task<T> PollUntilAsync<T>(Func<Task<T>> probe, Func<T, bool> done)
    {
        var deadline = DateTime.UtcNow + DeliveryTimeout;
        while (true)
        {
            var value = await probe();
            if (done(value) || DateTime.UtcNow > deadline)
                return value;
            await Task.Delay(TimeSpan.FromMilliseconds(250));
        }
    }

    private sealed record DeviceCountDto(string DeviceId, long Count);

    private sealed record StatsDto(long Total, Dictionary<string, long> ByStage, DeviceCountDto[] TopDevices);
}
