namespace EdgeSchemaGuard.Contracts;

/// <summary>Sensor telemetry as published on <c>sensors/{deviceId}/telemetry</c>.</summary>
public sealed record TelemetryReading(
    string DeviceId,
    DateTimeOffset Timestamp,
    double TemperatureC,
    double HumidityPct,
    double BatteryV);
