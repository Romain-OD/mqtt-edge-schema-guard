using MessageValidation;

namespace EdgeSchemaGuard.Contracts;

/// <summary>Envelope published to <c>quarantine/{deviceId}/errors</c> for every rejected payload.</summary>
public sealed record QuarantineRecord(
    string DeviceId,
    string SourceTopic,
    string Stage,
    IReadOnlyList<MessageValidationError> Errors,
    string RawPayload,
    DateTimeOffset RejectedAt);

public static class QuarantineStages
{
    /// <summary>Rejected at the broker boundary (headers, JSON shape, required fields). Never delivered.</summary>
    public const string Broker = "broker";

    /// <summary>Delivered, but rejected by the processor's business rules (ranges, clock skew).</summary>
    public const string Processor = "processor";
}
