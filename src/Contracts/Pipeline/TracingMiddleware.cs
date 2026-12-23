using System.Diagnostics;
using MessageValidation;

namespace EdgeSchemaGuard.Contracts.Pipeline;

/// <summary>One span per message through the validation pipeline, tagged with the outcome.</summary>
public sealed class TracingMiddleware : IMessageMiddleware
{
    public const string ActivitySourceName = "EdgeSchemaGuard.Pipeline";
    private static readonly ActivitySource Source = new(ActivitySourceName);

    public async Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        using var activity = Source.StartActivity($"validate {context.Source}", ActivityKind.Consumer);
        activity?.SetTag("messaging.system", "mqtt");
        activity?.SetTag("messaging.destination.name", context.Source);
        activity?.SetTag("edge.device_id", Topics.DeviceIdFromTopic(context.Source));
        if (context.Metadata.TryGetValue("mqtt.clientId", out var clientId))
            activity?.SetTag("messaging.client.id", clientId);

        await next(context, ct).ConfigureAwait(false);

        if (activity is null)
            return;

        if (context.ValidationResult is { IsValid: false } result)
        {
            activity.SetTag("validation.outcome", "rejected");
            activity.SetTag("validation.errors", string.Join("; ", result.Errors.Select(e => $"{e.PropertyName}: {e.ErrorMessage}")));
            activity.SetStatus(ActivityStatusCode.Error, "validation failed");
        }
        else
        {
            activity.SetTag("validation.outcome", context.MessageType is null ? "unmapped" : "accepted");
        }
    }
}
