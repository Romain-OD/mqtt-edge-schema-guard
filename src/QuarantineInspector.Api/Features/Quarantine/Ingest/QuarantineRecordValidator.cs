using EdgeSchemaGuard.Contracts;
using FluentValidation;

namespace QuarantineInspector.Api.Features.Quarantine.Ingest;

public sealed class QuarantineRecordValidator : AbstractValidator<QuarantineRecord>
{
    public QuarantineRecordValidator()
    {
        RuleFor(r => r.DeviceId).NotEmpty();
        RuleFor(r => r.Stage).Must(QuarantineStageNames.IsKnown)
            .WithMessage($"Stage must be '{QuarantineStages.Broker}' or '{QuarantineStages.Processor}'.");
        RuleFor(r => r.Errors).NotEmpty();
    }
}

internal static class QuarantineStageNames
{
    public static bool IsKnown(string? stage) =>
        stage is QuarantineStages.Broker or QuarantineStages.Processor;
}
