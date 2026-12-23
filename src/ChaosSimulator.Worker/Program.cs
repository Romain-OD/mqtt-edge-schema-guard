using ChaosSimulator.Worker.Publishing;

var builder = Host.CreateApplicationBuilder(args);
builder.AddServiceDefaults();

builder.Services.AddOptions<ChaosOptions>()
    .BindConfiguration(ChaosOptions.Section)
    .Validate(o => o.MessagesPerSecond is > 0 and <= 10_000, "Chaos:MessagesPerSecond must be in (0, 10000].")
    .ValidateOnStart();
builder.Services.AddHostedService<ChaosPublisher>();

builder.Build().Run();
