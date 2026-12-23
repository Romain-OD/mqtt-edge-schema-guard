using System.Text.Json;
using MessageValidation;

namespace EdgeSchemaGuard.Contracts.Pipeline;

public sealed class SystemTextJsonMessageDeserializer : IMessageDeserializer
{
    public object Deserialize(byte[] payload, Type targetType) =>
        JsonSerializer.Deserialize(payload, targetType, EdgeJson.Options)
        ?? throw new JsonException("Payload deserialized to null.");
}
