using System.ComponentModel.DataAnnotations;

namespace EdgeBroker.Host.Broker;

public sealed class BrokerOptions
{
    public const string Section = "Mqtt";

    [Range(1, 65535)]
    public int Port { get; set; } = 1883;
}
