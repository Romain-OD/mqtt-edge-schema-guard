var builder = DistributedApplication.CreateBuilder(args);

// Fixed MQTT port so you can point MQTTX / mosquitto_sub at localhost:1883 while the demo runs.
var broker = builder.AddDotnetProject("edge-broker", "../EdgeBroker.Host/EdgeBroker.Host.csproj")
    .WithEndpoint("mqtt", endpoint =>
    {
        endpoint.UriScheme = "tcp";
        endpoint.Port = 1883;
        endpoint.TargetPort = 1883;
        endpoint.IsProxied = false;
    })
    .WithEnvironment("Mqtt__Port", "1883")
    .WithHttpHealthCheck("/health");

var mqtt = broker.GetEndpoint("mqtt");

builder.AddDotnetProject("telemetry-processor", "../TelemetryProcessor.Worker/TelemetryProcessor.Worker.csproj")
    .WithEnvironment("Mqtt__Uri", mqtt)
    .WaitFor(broker);

builder.AddDotnetProject("quarantine-inspector", "../QuarantineInspector.Api/QuarantineInspector.Api.csproj")
    .WithEnvironment("Mqtt__Uri", mqtt)
    .WithHttpHealthCheck("/health")
    .WithUrlForEndpoint("http", url => { url.Url = "/api/quarantine"; url.DisplayText = "Quarantine"; })
    .WaitFor(broker);

builder.AddDotnetProject("chaos-simulator", "../ChaosSimulator.Worker/ChaosSimulator.Worker.csproj")
    .WithEnvironment("Mqtt__Uri", mqtt)
    .WaitFor(broker);

builder.Build().Run();
