using System.Globalization;
using EdgeSchemaGuard.Contracts;
using FluentValidation;

namespace TelemetryProcessor.Worker.Validation;

/// <summary>
/// Semantic rules only: the broker already rejected structurally invalid payloads.
/// Ranges match the physical sensor spec, so anything outside is a faulty reading.
/// </summary>
public sealed class TelemetryRangeValidator : AbstractValidator<TelemetryReading>
{
    public static readonly TimeSpan MaxClockSkew = TimeSpan.FromMinutes(5);

    public TelemetryRangeValidator(TimeProvider timeProvider)
    {
        RuleFor(r => r.DeviceId).NotEmpty();

        RuleFor(r => r.TemperatureC)
            .InclusiveBetween(-40, 85)
            .WithMessage(r => OutOfRange(nameof(r.TemperatureC), r.TemperatureC, -40, 85));

        RuleFor(r => r.HumidityPct)
            .InclusiveBetween(0, 100)
            .WithMessage(r => OutOfRange(nameof(r.HumidityPct), r.HumidityPct, 0, 100));

        RuleFor(r => r.BatteryV)
            .InclusiveBetween(2.5, 4.2)
            .WithMessage(r => OutOfRange(nameof(r.BatteryV), r.BatteryV, 2.5, 4.2));

        RuleFor(r => r.Timestamp)
            .Must(ts => ts <= timeProvider.GetUtcNow() + MaxClockSkew)
            .WithMessage(r => string.Create(
                CultureInfo.InvariantCulture,
                $"Timestamp {r.Timestamp:O} is more than {MaxClockSkew.TotalMinutes} minutes in the future"));
    }

    private static string OutOfRange(string property, double value, double min, double max) =>
        string.Create(CultureInfo.InvariantCulture, $"{property} {value} outside sensor range [{min}, {max}]");
}
