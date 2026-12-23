using EdgeSchemaGuard.Contracts;
using MessageValidation;
using QuarantineInspector.Api.Features.Quarantine.Store;

namespace QuarantineInspector.Api.Features.Quarantine.Ingest;

public sealed class QuarantineRecordHandler(QuarantineStore store) : IMessageHandler<QuarantineRecord>
{
    public Task HandleAsync(QuarantineRecord message, MessageContext context, CancellationToken cancellationToken)
    {
        store.Add(message);
        return Task.CompletedTask;
    }
}
