using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using EdgeSchemaGuard.Contracts;

namespace ChaosSimulator.Worker.Traffic;

/// <summary>
/// Produces the simulated traffic: a fleet of devices doing plausible random walks, with ~20% of
/// messages deliberately broken in one of four ways. Deterministic for a given <see cref="Random"/>
/// seed and clock values; no I/O. Not thread-safe (owned by a single publishing loop).
/// </summary>
public sealed class TelemetryGenerator(Random random)
{
    /// <summary>Share of messages that are valid; the rest is split evenly across the four failure kinds.</summary>
    public const double ValidShare = 0.80;

    private static readonly (string Prefix, int Count)[] FleetLayout =
        [("boiler", 4), ("hvac", 8), ("coldroom", 4), ("freezer", 4), ("pump", 4)];

    private static readonly string[] RequiredFields = ["deviceId", "timestamp", "temperatureC", "humidityPct", "batteryV"];

    private readonly Device[] _fleet = CreateFleet(random);

    public static IReadOnlyList<string> DeviceIds { get; } =
        [.. FleetLayout.SelectMany(l => Enumerable.Range(1, l.Count).Select(i => $"{l.Prefix}-{i:00}"))];

    public ChaosMessage Next(DateTimeOffset now)
    {
        var device = _fleet[random.Next(_fleet.Length)];
        device.Step(random);
        var reading = new TelemetryReading(device.Id, now, Round(device.TemperatureC), Round(device.HumidityPct), Round(device.BatteryV));
        var topic = Topics.SensorTelemetry(device.Id);

        return PickKind() switch
        {
            TrafficKind.MalformedJson => new(topic, Malformed(reading), Topics.TelemetryContentType, TrafficKind.MalformedJson),
            TrafficKind.MissingField => new(topic, MissingField(reading), Topics.TelemetryContentType, TrafficKind.MissingField),
            TrafficKind.MissingHeader => new(topic, Serialize(reading), random.Next(2) == 0 ? null : "text/plain", TrafficKind.MissingHeader),
            TrafficKind.OutOfRange => new(topic, Serialize(OutOfRange(reading)), Topics.TelemetryContentType, TrafficKind.OutOfRange),
            _ => new(topic, Serialize(reading), Topics.TelemetryContentType, TrafficKind.Valid),
        };
    }

    private TrafficKind PickKind()
    {
        var roll = random.NextDouble();
        if (roll < ValidShare)
            return TrafficKind.Valid;

        var badSlice = (1 - ValidShare) / 4;
        return (int)((roll - ValidShare) / badSlice) switch
        {
            0 => TrafficKind.MalformedJson,
            1 => TrafficKind.MissingField,
            2 => TrafficKind.MissingHeader,
            _ => TrafficKind.OutOfRange,
        };
    }

    // A non-null record always serializes to a JSON object.
    private static JsonObject ToNode(TelemetryReading reading) => JsonSerializer.SerializeToNode(reading, EdgeJson.Options)!.AsObject();

    private byte[] Malformed(TelemetryReading reading)
    {
        switch (random.Next(3))
        {
            case 0:
                var json = Serialize(reading);
                return json[..random.Next(1, json.Length - 1)];
            case 1:
                var garbage = new byte[random.Next(8, 64)];
                random.NextBytes(garbage);
                return garbage;
            default:
                var node = ToNode(reading);
                node["temperatureC"] = "hot";
                return Encoding.UTF8.GetBytes(node.ToJsonString());
        }
    }

    private byte[] MissingField(TelemetryReading reading)
    {
        var node = ToNode(reading);
        node.Remove(RequiredFields[random.Next(RequiredFields.Length)]);
        return Encoding.UTF8.GetBytes(node.ToJsonString());
    }

    private TelemetryReading OutOfRange(TelemetryReading reading) => random.Next(4) switch
    {
        0 => reading with { TemperatureC = 412.7 },
        1 => reading with { HumidityPct = -3 },
        2 => reading with { BatteryV = 9.9 },
        _ => reading with { Timestamp = reading.Timestamp.AddHours(1) },
    };

    private static byte[] Serialize(TelemetryReading reading) => JsonSerializer.SerializeToUtf8Bytes(reading, EdgeJson.Options);

    private static double Round(double value) => Math.Round(value, 2);

    private static Device[] CreateFleet(Random random) =>
        [.. DeviceIds.Select(id => new Device(
            id,
            temperatureC: 18 + random.NextDouble() * 7,
            humidityPct: 35 + random.NextDouble() * 25,
            batteryV: 3.0 + random.NextDouble() * 1.1))];

    private sealed class Device(string id, double temperatureC, double humidityPct, double batteryV)
    {
        public string Id { get; } = id;
        public double TemperatureC { get; private set; } = temperatureC;
        public double HumidityPct { get; private set; } = humidityPct;
        public double BatteryV { get; private set; } = batteryV;

        public void Step(Random random)
        {
            TemperatureC = Math.Clamp(TemperatureC + (random.NextDouble() - 0.5) * 0.2, 18, 25);
            HumidityPct = Math.Clamp(HumidityPct + (random.NextDouble() - 0.5) * 0.6, 35, 60);
            BatteryV -= random.NextDouble() * 0.0005;
            if (BatteryV < 3.0)
                BatteryV = 4.1; // battery swapped
        }
    }
}
