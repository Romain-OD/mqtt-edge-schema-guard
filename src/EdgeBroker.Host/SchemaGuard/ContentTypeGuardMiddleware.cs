using EdgeSchemaGuard.Contracts;
using MessageValidation;

namespace EdgeBroker.Host.SchemaGuard;

/// <summary>
/// Rejects mapped publishes whose MQTT v5 content-type is not JSON. Marks the context invalid and
/// keeps going so the failure flows through the normal failure handling.
/// </summary>
public sealed class ContentTypeGuardMiddleware : IMessageMiddleware
{
    public const string PropertyName = "$header.content-type";

    public Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        if (context.MessageType is not null)
        {
            var contentType = context.Metadata.TryGetValue("mqtt.contentType", out var value) ? value as string : null;
            if (!string.Equals(contentType, Topics.TelemetryContentType, StringComparison.OrdinalIgnoreCase))
            {
                var actual = string.IsNullOrEmpty(contentType) ? "missing" : $"'{contentType}'";
                context.ValidationResult = MessageValidationResult.Failure(
                    [new MessageValidationError(PropertyName, $"Content-type must be '{Topics.TelemetryContentType}' (was {actual}).")]);
            }
        }

        return next(context, ct);
    }
}
