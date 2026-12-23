using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Formatter;

namespace EdgeSchemaGuard.Contracts.Mqtt;

public static partial class MqttConnection
{
    /// <summary>Config key for the broker URI; Aspire injects <c>Mqtt__Uri=tcp://host:port</c>.</summary>
    public const string UriKey = "Mqtt:Uri";

    public static Uri BrokerUri(IConfiguration configuration) =>
        new(configuration[UriKey] ?? "tcp://localhost:1883");

    public static MqttClientOptions Options(IConfiguration configuration, string clientId)
    {
        var uri = BrokerUri(configuration);
        return new MqttClientOptionsBuilder()
            .WithTcpServer(uri.Host, uri.Port)
            .WithClientId(clientId)
            .WithProtocolVersion(MqttProtocolVersion.V500)
            .WithCleanSession()
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(15))
            .Build();
    }

    /// <summary>Connects (and re-connects) with capped exponential back-off until cancelled.</summary>
    public static async Task ConnectWithRetryAsync(IMqttClient client, MqttClientOptions options, ILogger logger, CancellationToken ct)
    {
        var delay = TimeSpan.FromMilliseconds(250);
        while (!ct.IsCancellationRequested && !client.IsConnected)
        {
            try
            {
                await client.ConnectAsync(options, ct).ConfigureAwait(false);
                LogConnected(logger, options.ClientId);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogConnectFailed(logger, ex.Message, delay);
                await Task.Delay(delay, ct).ConfigureAwait(false);
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 5_000));
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Connected to MQTT broker as {ClientId}")]
    private static partial void LogConnected(ILogger logger, string clientId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "MQTT connect failed ({Error}); retrying in {Delay}")]
    private static partial void LogConnectFailed(ILogger logger, string error, TimeSpan delay);
}
