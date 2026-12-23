using System.Diagnostics.Metrics;

namespace EdgeBroker.Host.Broker;

public sealed class BrokerMetrics
{
    public const string MeterName = "EdgeSchemaGuard.Broker";

    private readonly Counter<long> _rejected;
    private int _clients;

    public BrokerMetrics(IMeterFactory meterFactory)
    {
        var meter = meterFactory.Create(MeterName);
        _rejected = meter.CreateCounter<long>(
            "edge.broker.rejected", unit: "{message}", description: "Publishes blocked at the broker boundary, by reason.");
        meter.CreateObservableGauge(
            "edge.broker.clients", () => Volatile.Read(ref _clients), unit: "{client}", description: "Currently connected MQTT clients.");
    }

    /// <param name="reason"><c>header</c>, <c>malformed</c> or <c>schema</c>.</param>
    public void Rejected(string reason) => _rejected.Add(1, new KeyValuePair<string, object?>("reason", reason));

    public void ClientConnected() => Interlocked.Increment(ref _clients);

    public void ClientDisconnected() => Interlocked.Decrement(ref _clients);
}
