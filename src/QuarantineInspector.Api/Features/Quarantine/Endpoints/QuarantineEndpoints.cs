using EdgeSchemaGuard.Contracts;
using Microsoft.AspNetCore.Http.HttpResults;
using QuarantineInspector.Api.Features.Quarantine.Ingest;
using QuarantineInspector.Api.Features.Quarantine.Store;

namespace QuarantineInspector.Api.Features.Quarantine.Endpoints;

public static class QuarantineEndpoints
{
    public const int DefaultTake = 50;
    public const int MaxTake = 500;

    public static void Map(IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/quarantine").WithTags("Quarantine");

        group.MapGet("/", List)
            .WithName("ListQuarantineRecords")
            .WithSummary("Latest quarantined messages, newest first, optionally filtered by device and stage.");

        group.MapGet("/stats", (QuarantineStore store) => TypedResults.Ok(store.Stats()))
            .WithName("GetQuarantineStats")
            .WithSummary("Running totals since start (or last clear): by stage, top rejection reasons and devices.");

        group.MapGet("/{deviceId}", ForDevice)
            .WithName("GetDeviceQuarantineRecords")
            .WithSummary("Latest quarantined messages for one device; 404 if none are buffered.");

        group.MapDelete("/", (QuarantineStore store) =>
            {
                store.Clear();
                return TypedResults.NoContent();
            })
            .WithName("ClearQuarantine")
            .WithSummary("Clears the buffer and resets totals.");
    }

    private static Results<Ok<IReadOnlyList<QuarantineRecord>>, ValidationProblem> List(
        QuarantineStore store, string? deviceId, string? stage, int? take)
    {
        var errors = new Dictionary<string, string[]>();
        var limit = ValidateTake(take, errors);
        if (!string.IsNullOrEmpty(stage) && !QuarantineStageNames.IsKnown(stage))
            errors["stage"] = [$"Must be '{QuarantineStages.Broker}' or '{QuarantineStages.Processor}'."];
        if (errors.Count > 0)
            return TypedResults.ValidationProblem(errors);

        return TypedResults.Ok(store.Query(NullIfEmpty(deviceId), NullIfEmpty(stage), limit));
    }

    private static Results<Ok<IReadOnlyList<QuarantineRecord>>, ValidationProblem, ProblemHttpResult> ForDevice(
        QuarantineStore store, string deviceId, int? take)
    {
        var errors = new Dictionary<string, string[]>();
        var limit = ValidateTake(take, errors);
        if (errors.Count > 0)
            return TypedResults.ValidationProblem(errors);

        var records = store.Query(deviceId, stage: null, limit);
        return records.Count > 0
            ? TypedResults.Ok(records)
            : TypedResults.Problem(
                statusCode: StatusCodes.Status404NotFound,
                title: "No quarantined messages",
                detail: $"No quarantine records are buffered for device '{deviceId}'.");
    }

    private static int ValidateTake(int? take, Dictionary<string, string[]> errors)
    {
        var value = take ?? DefaultTake;
        if (value is < 1 or > MaxTake)
            errors["take"] = [$"Must be between 1 and {MaxTake}."];
        return value;
    }

    private static string? NullIfEmpty(string? value) => string.IsNullOrEmpty(value) ? null : value;
}
