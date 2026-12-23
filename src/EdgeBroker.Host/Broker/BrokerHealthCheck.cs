using Microsoft.Extensions.Diagnostics.HealthChecks;
using MQTTnet.Server;

namespace EdgeBroker.Host.Broker;

public sealed class BrokerHealthCheck(MqttServer server) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(server.IsStarted
            ? HealthCheckResult.Healthy("MQTT broker is listening.")
            : HealthCheckResult.Unhealthy("MQTT broker is not started."));
}
