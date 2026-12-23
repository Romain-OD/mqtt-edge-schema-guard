using System.Text.Json;
using MessageValidation;

namespace EdgeSchemaGuard.Contracts.Pipeline;

/// <summary>
/// Replaces the stock <see cref="DeserializationMiddleware"/>. A poison payload becomes a validation
/// failure (and flows into the configured failure behaviour) instead of an exception that would
/// tear down the MQTT connection that delivered it.
/// </summary>
public sealed class SafeDeserializationMiddleware(IMessageDeserializer deserializer) : IMessageMiddleware
{
    public async Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        if (context.MessageType is null)
            return;

        // An earlier guard (e.g. headers) already rejected it: don't bother parsing.
        if (context.ValidationResult is { IsValid: false })
        {
            await next(context, ct).ConfigureAwait(false);
            return;
        }

        try
        {
            context.Message ??= deserializer.Deserialize(context.RawPayload, context.MessageType);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException or ArgumentException)
        {
            context.ValidationResult = MessageValidationResult.Failure(
                [new MessageValidationError("$payload", $"Malformed JSON: {ex.Message}")]);
        }

        await next(context, ct).ConfigureAwait(false);
    }
}
