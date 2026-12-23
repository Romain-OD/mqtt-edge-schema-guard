namespace ChaosSimulator.Worker.Traffic;

public enum TrafficKind
{
    Valid,
    MalformedJson,
    MissingField,
    MissingHeader,
    OutOfRange,
}

public static class TrafficKinds
{
    public static readonly TrafficKind[] All = Enum.GetValues<TrafficKind>();

    /// <summary>Metric tag value for <c>edge.chaos.published{kind}</c>.</summary>
    public static string Tag(this TrafficKind kind) => kind switch
    {
        TrafficKind.Valid => "valid",
        TrafficKind.MalformedJson => "malformed_json",
        TrafficKind.MissingField => "missing_field",
        TrafficKind.MissingHeader => "missing_header",
        TrafficKind.OutOfRange => "out_of_range",
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
    };
}

/// <summary>One simulated publish: what to send, where, with which content type, and why.</summary>
public sealed record ChaosMessage(string Topic, byte[] Payload, string? ContentType, TrafficKind Kind);
