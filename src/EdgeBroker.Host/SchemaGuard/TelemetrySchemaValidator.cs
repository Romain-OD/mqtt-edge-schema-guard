using EdgeSchemaGuard.Contracts;
using FluentValidation;

namespace EdgeBroker.Host.SchemaGuard;

/// <summary>Structural checks only; value ranges are the processor's business rules.</summary>
public sealed class TelemetrySchemaValidator : AbstractValidator<TelemetryReading>
{
    public const int MaxDeviceIdLength = 64;

    public TelemetrySchemaValidator()
    {
        RuleFor(r => r.DeviceId).NotEmpty().MaximumLength(MaxDeviceIdLength);
        RuleFor(r => r.Timestamp).NotEqual(default(DateTimeOffset)).WithMessage("'Timestamp' is required.");
    }
}
