using System.Globalization;
using Microsoft.Extensions.Configuration;

var builder = DistributedApplication.CreateBuilder(args);

// Fixed MQTT port so you can point MQTTX / mosquitto_sub at localhost:1883 while the demo runs.
// Override with MqttPort=NNNN (integration tests pick a free port so they don't collide with the demo).
var mqttPort = builder.Configuration.GetValue("MqttPort", 1883);

var broker = builder.AddDotnetProject("edge-broker", "../EdgeBroker.Host/EdgeBroker.Host.csproj")
    .WithEndpoint("mqtt", endpoint =>
    {
        endpoint.UriScheme = "tcp";
        endpoint.Port = mqttPort;
        endpoint.TargetPort = mqttPort;
        endpoint.IsProxied = false;
    })
    .WithEnvironment("Mqtt__Port", mqttPort.ToString(CultureInfo.InvariantCulture))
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
