using EdgeSchemaGuard.Contracts;
using EdgeSchemaGuard.Contracts.Pipeline;
using MessageValidation;
using MessageValidation.FluentValidation;
using MessageValidation.MqttNet;
using QuarantineInspector.Api.Features.Quarantine.Endpoints;
using QuarantineInspector.Api.Features.Quarantine.Ingest;
using QuarantineInspector.Api.Features.Quarantine.Store;

namespace QuarantineInspector.Api.Features.Quarantine;

public static class QuarantineModule
{
    public static IHostApplicationBuilder AddQuarantine(this IHostApplicationBuilder builder)
    {
        var services = builder.Services;

        services.AddOptions<QuarantineOptions>()
            .BindConfiguration(QuarantineOptions.SectionName)
            .ValidateDataAnnotations()
            .ValidateOnStart();
        services.AddSingleton(TimeProvider.System);
        services.AddSingleton<QuarantineStore>();

        // Dog-food: the inspector consumes quarantine records through the same pipeline it reports on.
        services.AddMessageValidation(
            options =>
            {
                options.MapSource<QuarantineRecord>(Topics.QuarantineRecordFilter);
                options.DefaultFailureBehavior = FailureBehavior.Log;
            },
            pipeline => pipeline
                .UseMiddleware<TracingMiddleware>()
                .UseMiddleware<MetricsMiddleware>()
                .UseMiddleware<TypeResolutionMiddleware>()
                .UseMiddleware<SafeDeserializationMiddleware>()
                .UseMiddleware<ValidationMiddleware>()
                .UseMiddleware<FailureHandlingMiddleware>()
                .UseMiddleware<HandlerDispatchMiddleware>());
        services.AddMessageDeserializer<SystemTextJsonMessageDeserializer>();
        services.AddMessageFluentValidation(typeof(QuarantineRecordValidator).Assembly);
        services.AddMessageHandler<QuarantineRecord, QuarantineRecordHandler>();
        services.AddMqttNetMessageValidation();
        services.AddHostedService<QuarantineSubscriber>();

        return builder;
    }

    public static IEndpointRouteBuilder MapQuarantineEndpoints(this IEndpointRouteBuilder app)
    {
        QuarantineEndpoints.Map(app);
        return app;
    }
}
