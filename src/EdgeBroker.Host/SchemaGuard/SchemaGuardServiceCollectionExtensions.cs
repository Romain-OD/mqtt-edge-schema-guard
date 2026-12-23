using EdgeSchemaGuard.Contracts;
using EdgeSchemaGuard.Contracts.Pipeline;
using MessageValidation;
using MessageValidation.FluentValidation;

namespace EdgeBroker.Host.SchemaGuard;

public static class SchemaGuardServiceCollectionExtensions
{
    public static IServiceCollection AddSchemaGuard(this IServiceCollection services)
    {
        services.AddSingleton(TimeProvider.System);

        // The broker pipeline must never throw: an exception inside InterceptingPublishAsync drops the
        // publisher's connection. Hence Custom failure behaviour and the safe deserializer.
        services.AddMessageValidation(
            options =>
            {
                options.MapSource<TelemetryReading>(Topics.SensorTelemetryFilter);
                options.DefaultFailureBehavior = FailureBehavior.Custom;
            },
            pipeline => pipeline
                .UseMiddleware<TracingMiddleware>()
                .UseMiddleware<MetricsMiddleware>()
                .UseMiddleware<TypeResolutionMiddleware>()
                .UseMiddleware<ContentTypeGuardMiddleware>()
                .UseMiddleware<SafeDeserializationMiddleware>()
                .UseMiddleware<ValidationMiddleware>()
                .UseMiddleware<FailureHandlingMiddleware>()
                .UseMiddleware<HandlerDispatchMiddleware>());

        services.AddMessageDeserializer<SystemTextJsonMessageDeserializer>();
        services.AddMessageFluentValidation(typeof(TelemetrySchemaValidator).Assembly);
        services.AddValidationFailureHandler<BrokerRejectionHandler>();

        return services;
    }
}
