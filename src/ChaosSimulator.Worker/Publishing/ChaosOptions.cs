namespace ChaosSimulator.Worker.Publishing;

public sealed class ChaosOptions
{
    public const string Section = "Chaos";

    public int MessagesPerSecond { get; set; } = 60;

    /// <summary>Optional seed for reproducible traffic; random when unset.</summary>
    public int? Seed { get; set; }
}
