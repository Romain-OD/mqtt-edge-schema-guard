using EdgeSchemaGuard.Contracts;
using EdgeSchemaGuard.Contracts.Pipeline;
using MessageValidation;
using MessageValidation.FluentValidation;
using MessageValidation.MqttNet;
using TelemetryProcessor.Worker.Ingestion;
using TelemetryProcessor.Worker.Persistence;
using TelemetryProcessor.Worker.Quarantine;

var builder = Host.CreateApplicationBuilder(args);
builder.AddServiceDefaults();

builder.Services.AddSingleton(TimeProvider.System);

builder.Services.AddMessageValidation(
    options =>
    {
        options.MapSource<TelemetryReading>(Topics.SensorTelemetryFilter);
        options.DefaultFailureBehavior = FailureBehavior.DeadLetter;
    },
    pipeline => pipeline
        .UseMiddleware<TracingMiddleware>()
        .UseMiddleware<MetricsMiddleware>()
        .UseMiddleware<TypeResolutionMiddleware>()
        // Defensive: the broker filters malformed JSON, but a poison pill must never throw here.
        .UseMiddleware<SafeDeserializationMiddleware>()
        .UseMiddleware<ValidationMiddleware>()
        .UseMiddleware<FailureHandlingMiddleware>()
        .UseMiddleware<HandlerDispatchMiddleware>());

builder.Services.AddMessageDeserializer<SystemTextJsonMessageDeserializer>();
builder.Services.AddMessageFluentValidation(typeof(Program).Assembly);
builder.Services.AddMessageHandler<TelemetryReading, TelemetryReadingHandler>();
builder.Services.AddDeadLetterHandler<QuarantineDeadLetterHandler>();
builder.Services.AddMqttNetMessageValidation();

builder.Services.AddSingleton<TelemetryStore>();
builder.Services.AddHostedService<MqttSubscriptionService>();

var host = builder.Build();

await host.Services.GetRequiredService<TelemetryStore>().InitializeAsync(CancellationToken.None);

await host.RunAsync();
