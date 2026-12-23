using EdgeBroker.Host.Broker;
using EdgeBroker.Host.SchemaGuard;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.Services.AddBroker();
builder.Services.AddSchemaGuard();

var app = builder.Build();

app.MapDefaultEndpoints();

app.Run();
