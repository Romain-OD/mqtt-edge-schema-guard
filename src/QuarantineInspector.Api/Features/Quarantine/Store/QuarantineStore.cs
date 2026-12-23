using EdgeSchemaGuard.Contracts;
using Microsoft.Extensions.Options;

namespace QuarantineInspector.Api.Features.Quarantine.Store;

public sealed record ReasonCount(string PropertyName, long Count);

public sealed record DeviceCount(string DeviceId, long Count);

public sealed record QuarantineStats(
    long Total,
    int Buffered,
    IReadOnlyDictionary<string, long> ByStage,
    IReadOnlyList<ReasonCount> TopReasons,
    IReadOnlyList<DeviceCount> TopDevices,
    DateTimeOffset Since);

/// <summary>Bounded ring buffer of the latest quarantine records plus running totals since start/clear.</summary>
// ponytail: in-memory, lost on restart; swap for a DB/log if you need retention.
public sealed class QuarantineStore(IOptions<QuarantineOptions> options, TimeProvider time)
{
    private const int TopN = 10;

    private readonly Lock _gate = new();
    private readonly QuarantineRecord?[] _buffer = new QuarantineRecord?[options.Value.Capacity];
    private readonly Dictionary<string, long> _byStage = NewStageCounts();
    private readonly Dictionary<string, long> _byReason = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _byDevice = new(StringComparer.Ordinal);
    private int _next;
    private int _count;
    private long _total;
    private DateTimeOffset _since = time.GetUtcNow();

    public void Add(QuarantineRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);

        lock (_gate)
        {
            _buffer[_next] = record;
            _next = (_next + 1) % _buffer.Length;
            _count = Math.Min(_count + 1, _buffer.Length);

            _total++;
            Increment(_byStage, record.Stage);
            Increment(_byDevice, record.DeviceId);
            foreach (var error in record.Errors)
                Increment(_byReason, error.PropertyName);
        }
    }

    /// <summary>Newest-first records, optionally filtered by device and/or stage.</summary>
    public IReadOnlyList<QuarantineRecord> Query(string? deviceId, string? stage, int take)
    {
        var result = new List<QuarantineRecord>(Math.Min(take, _buffer.Length));
        lock (_gate)
        {
            for (var i = 1; i <= _count && result.Count < take; i++)
            {
                var record = _buffer[(_next - i + _buffer.Length) % _buffer.Length]!; // i <= _count: slot is filled
                if (deviceId is not null && !string.Equals(record.DeviceId, deviceId, StringComparison.Ordinal))
                    continue;
                if (stage is not null && !string.Equals(record.Stage, stage, StringComparison.Ordinal))
                    continue;
                result.Add(record);
            }
        }

        return result;
    }

    public QuarantineStats Stats()
    {
        lock (_gate)
        {
            return new QuarantineStats(
                _total,
                _count,
                new Dictionary<string, long>(_byStage),
                [.. Top(_byReason).Select(kv => new ReasonCount(kv.Key, kv.Value))],
                [.. Top(_byDevice).Select(kv => new DeviceCount(kv.Key, kv.Value))],
                _since);
        }
    }

    public void Clear()
    {
        lock (_gate)
        {
            Array.Clear(_buffer);
            _next = 0;
            _count = 0;
            _total = 0;
            _byStage.Clear();
            foreach (var (stage, count) in NewStageCounts())
                _byStage[stage] = count;
            _byReason.Clear();
            _byDevice.Clear();
            _since = time.GetUtcNow();
        }
    }

    private static Dictionary<string, long> NewStageCounts() =>
        new(StringComparer.Ordinal) { [QuarantineStages.Broker] = 0, [QuarantineStages.Processor] = 0 };

    private static void Increment(Dictionary<string, long> counts, string key) =>
        counts[key] = counts.GetValueOrDefault(key) + 1;

    private static IEnumerable<KeyValuePair<string, long>> Top(Dictionary<string, long> counts) =>
        counts.OrderByDescending(kv => kv.Value).ThenBy(kv => kv.Key, StringComparer.Ordinal).Take(TopN);
}
