using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace EdgeSchemaGuard.Contracts;

public static class EdgeJson
{
    /// <summary>
    /// Strict web options: missing constructor parameters and nulls in non-nullable members
    /// fail deserialization instead of silently defaulting to 0 / null.
    /// </summary>
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        RespectRequiredConstructorParameters = true,
        RespectNullableAnnotations = true,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Skip,
        // Keeps quarantined rawPayload readable (quotes instead of \u0022 escapes). Output is only ever served as JSON.
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };
}
