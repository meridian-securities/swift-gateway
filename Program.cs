using Meridian.SwiftGateway.Services;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHostedService<MqConsumer>();
builder.Services.AddHostedService<SsiSubscriber>();
builder.Services.AddSingleton<StatusPublisher>();
var app = builder.Build();
app.MapGet("/health", () => "OK");
app.Run();
