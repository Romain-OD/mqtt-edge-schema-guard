using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace EdgeBroker.Host.Broker;

/// <summary>
/// Hands a "do not deliver" verdict from the validation pipeline (which cannot touch the MQTTnet
/// event args) to the interceptor registered right after it, keyed by publishing client id.
/// </summary>
public sealed class RejectionGate
{
    private readonly ConcurrentDictionary<string, string> _pending = new(StringComparer.Ordinal);

    public void Reject(string clientId, string reason) => _pending[clientId] = reason;

    public bool TryConsume(string? clientId, [NotNullWhen(true)] out string? reason)
    {
        reason = null;
        return clientId is not null && _pending.TryRemove(clientId, out reason);
    }

    public void Forget(string clientId) => _pending.TryRemove(clientId, out _);
}
