namespace EventHubCommon;

public sealed class EventHubOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public string EventHubName { get; set; } = string.Empty;
    public string ConsumerGroup { get; set; } = "$Default";
    public int PrefetchCount { get; set; } = 300;
    public int MaxConcurrentHandlers { get; set; } = 16;
    public int MaxBatchSize { get; set; } = 100;
    public int SendConcurrency { get; set; } = 4;
    public int SendQueueCapacity { get; set; } = 1000;
    public int SendBatchFlushIntervalSeconds { get; set; } = 2;
}

public sealed class PublisherOptions
{
    public int MaxBatchSize { get; set; } = 100;
    public int SendConcurrency { get; set; } = 4;
    public int SendQueueCapacity { get; set; } = 1000;
    public int SendBatchFlushIntervalSeconds { get; set; } = 2;
}

public sealed class ConsumerOptions
{
    public bool AutoCheckpoint { get; set; } = true;
    public int MaxConcurrentHandlers { get; set; } = 16;
    public int PrefetchCount { get; set; } = 300;
}

public sealed class RedisCheckpointOptions
{
    public string Configuration { get; set; } = "localhost";
    public string KeyPrefix { get; set; } = "eventhub:checkpoint";
    public int OwnershipTtlSeconds { get; set; } = 300;
}

public sealed class BlobCheckpointOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public string ContainerName { get; set; } = "eventhub-checkpoints";
}
