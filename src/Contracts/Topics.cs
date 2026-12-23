namespace EdgeSchemaGuard.Contracts;

public static class Topics
{
    public const string SensorTelemetryFilter = "sensors/+/telemetry";
    public const string QuarantineFilter = "quarantine/#";
    public const string QuarantineRecordFilter = "quarantine/+/errors";

    /// <summary>Content type every sensor publish must carry (MQTT v5 content-type property).</summary>
    public const string TelemetryContentType = "application/json";

    public static string SensorTelemetry(string deviceId) => $"sensors/{deviceId}/telemetry";

    public static string Quarantine(string deviceId) => $"quarantine/{deviceId}/errors";

    /// <summary>Second topic level, e.g. <c>sensors/dev-01/telemetry</c> ? <c>dev-01</c>.</summary>
    public static string DeviceIdFromTopic(string topic)
    {
        var parts = topic.Split('/');
        return parts.Length > 1 && parts[1].Length > 0 ? parts[1] : "unknown";
    }
}
