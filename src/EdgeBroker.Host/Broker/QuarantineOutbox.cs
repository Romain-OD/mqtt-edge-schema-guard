using System.Threading.Channels;
using EdgeSchemaGuard.Contracts;

namespace EdgeBroker.Host.Broker;

/// <summary>
/// Decouples quarantine publishing from the publish interceptor: the failure handler never blocks
/// (or throws) on the publisher's connection, and the injected message never re-enters the
/// interceptor on that same call stack.
/// </summary>
public sealed class QuarantineOutbox
{
    private readonly Channel<QuarantineRecord> _channel = Channel.CreateBounded<QuarantineRecord>(
        new BoundedChannelOptions(1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
        });

    public void Enqueue(QuarantineRecord record) => _channel.Writer.TryWrite(record);

    public IAsyncEnumerable<QuarantineRecord> ReadAllAsync(CancellationToken ct) => _channel.Reader.ReadAllAsync(ct);
}
