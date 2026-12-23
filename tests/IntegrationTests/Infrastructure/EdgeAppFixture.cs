using System.Net.Http.Json;
using System.Net.Sockets;
using Aspire.Hosting;
using EdgeSchemaGuard.Contracts;

namespace IntegrationTests.Infrastructure;

/// <summary>
/// Boots the whole Aspire AppHost once per test run (no Docker needed: every resource is a .NET project)
/// and waits until the system is ready end to end, not merely "Running".
/// </summary>
public sealed class EdgeAppFixture : IAsyncLifetime
{
    public static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(4);

    private DistributedApplication? _app;
    private HttpClient? _inspector;

    public int MqttPort { get; } = GetFreeTcpPort();

    public HttpClient Inspector => _inspector ?? throw new InvalidOperationException("Fixture not initialized.");

    public static string NewDeviceId() => $"it-{Guid.NewGuid():N}"[..12];

    public static TelemetryReading ValidReading(string deviceId) =>
        new(deviceId, DateTimeOffset.UtcNow, TemperatureC: 21.5, HumidityPct: 45, BatteryV: 3.7);

    public Task<MqttProbe> ConnectAsync(params string[] topicFilters) =>
        MqttProbe.ConnectAsync(MqttPort, CancellationToken.None, topicFilters);

    public async Task InitializeAsync()
    {
        using var cts = new CancellationTokenSource(StartupTimeout);
        var ct = cts.Token;

        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.AppHost>([$"MqttPort={MqttPort}"], ct);
        _app = await builder.BuildAsync(ct);
        await _app.StartAsync(ct);

        await _app.ResourceNotifications.WaitForResourceHealthyAsync("edge-broker", ct);
        await _app.ResourceNotifications.WaitForResourceHealthyAsync("quarantine-inspector", ct);
        await _app.ResourceNotifications.WaitForResourceAsync("telemetry-processor", KnownResourceStates.Running, ct);

        _inspector = _app.CreateHttpClient("quarantine-inspector");
        await WaitUntilPipelineIsLiveAsync(ct);
    }

    public async Task DisposeAsync()
    {
        _inspector?.Dispose();
        if (_app is not null)
            await _app.DisposeAsync();
    }

    /// <summary>
    /// "Running" doesn't mean the processor and inspector have subscribed yet (clean sessions drop anything
    /// published before). Push a canary out-of-range reading until it shows up in the inspector API.
    /// </summary>
    private async Task WaitUntilPipelineIsLiveAsync(CancellationToken ct)
    {
        var canary = NewDeviceId();
        await using var probe = await ConnectAsync();

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            await probe.PublishReadingAsync(ValidReading(canary) with { TemperatureC = 999 }, ct);
            await Task.Delay(TimeSpan.FromSeconds(1), ct);

            using var response = await Inspector.GetAsync(new Uri($"/api/quarantine/{canary}", UriKind.Relative), ct);
            if (response.IsSuccessStatusCode)
            {
                var records = await response.Content.ReadFromJsonAsync<QuarantineRecord[]>(EdgeJson.Options, ct);
                if (records is { Length: > 0 })
                    return;
            }
        }
    }

    private static int GetFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

[CollectionDefinition(Name)]
public sealed class EdgeAppCollection : ICollectionFixture<EdgeAppFixture>
{
    public const string Name = "edge-app";
}
