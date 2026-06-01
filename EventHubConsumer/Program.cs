using EventHubCommon;
using EventHubConsumer.Services;
using Microsoft.Extensions.Options;
using Azure.Storage.Blobs;

var builder = WebApplication.CreateBuilder(args);

builder.Configuration.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
    .AddEnvironmentVariables();

builder.Services.Configure<EventHubOptions>(builder.Configuration.GetSection("EventHub"));
builder.Services.Configure<RedisCheckpointOptions>(builder.Configuration.GetSection("Redis"));
builder.Services.Configure<BlobCheckpointOptions>(builder.Configuration.GetSection("BlobCheckpoint"));

var redisStore = new RedisCheckpointStore(builder.Configuration.GetSection("Redis").Get<RedisCheckpointOptions>() ?? new RedisCheckpointOptions());
builder.Services.AddSingleton(redisStore);
builder.Services.AddSingleton<ICheckpointCache>(sp => sp.GetRequiredService<RedisCheckpointStore>());

builder.Services.AddSingleton(sp =>
{
    var blobOptions = sp.GetRequiredService<IOptions<BlobCheckpointOptions>>().Value;
    var client = new BlobContainerClient(blobOptions.ConnectionString, blobOptions.ContainerName);
    try
    {
        client.CreateIfNotExists();
    }
    catch
    {
        // ignore container creation failures here; runtime will report storage access issues
    }
    return client;
});

builder.Services.AddHostedService<EventHubConsumerBackgroundService>();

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
