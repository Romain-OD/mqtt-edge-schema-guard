using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Server;

namespace EdgeBroker.Host.Broker;

public static class BrokerServiceCollectionExtensions
{
    public static IServiceCollection AddBroker(this IServiceCollection services)
    {
        services.AddOptions<BrokerOptions>()
            .BindConfiguration(BrokerOptions.Section)
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddSingleton(sp =>
        {
            var port = sp.GetRequiredService<IOptions<BrokerOptions>>().Value.Port;
            var options = new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(port)
                .Build();
            return new MqttServerFactory().CreateMqttServer(options);
        });

        services.AddSingleton<RejectionGate>();
        services.AddSingleton<QuarantineOutbox>();
        services.AddSingleton<BrokerMetrics>();
        services.AddHostedService<BrokerService>();

        services.AddHealthChecks().AddCheck<BrokerHealthCheck>("mqtt-broker", tags: ["ready"]);

        return services;
    }
}
