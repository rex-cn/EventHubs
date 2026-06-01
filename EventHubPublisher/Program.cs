using EventHubCommon;
using EventHubPublisher.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Configuration.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
    .AddEnvironmentVariables();

builder.Services.Configure<EventHubOptions>(builder.Configuration.GetSection("EventHub"));
builder.Services.Configure<PublisherOptions>(builder.Configuration.GetSection("Publisher"));
builder.Services.Configure<RedisCheckpointOptions>(builder.Configuration.GetSection("Redis"));

builder.Services.AddSingleton<EventHubPublisherQueue>();
builder.Services.AddHostedService<EventHubPublisherBackgroundService>();

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseAuthorization();
app.MapControllers();
app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));

app.Run();
