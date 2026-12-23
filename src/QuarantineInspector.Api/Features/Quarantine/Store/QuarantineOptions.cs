using System.ComponentModel.DataAnnotations;

namespace QuarantineInspector.Api.Features.Quarantine.Store;

public sealed class QuarantineOptions
{
    public const string SectionName = "Quarantine";

    /// <summary>Maximum number of records kept in the ring buffer (oldest evicted first).</summary>
    [Range(1, 1_000_000)]
    public int Capacity { get; set; } = 1000;
}
