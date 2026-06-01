using System.Text.Json;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Processor;
using Azure.Messaging.EventHubs.Primitives;
using StackExchange.Redis;

namespace EventHubCommon;

public sealed class RedisCheckpointStore : ICheckpointCache, IDisposable
{
    private static readonly JsonSerializerOptions SerializerOptions = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly IDatabase _database;
    private readonly RedisCheckpointOptions _options;

    public RedisCheckpointStore(RedisCheckpointOptions options)
    {
        _options = options;
        _multiplexer = ConnectionMultiplexer.Connect(options.Configuration);
        _database = _multiplexer.GetDatabase();
    }

    public void Dispose()
    {
        _multiplexer.Dispose();
    }

    public async Task<IEnumerable<EventProcessorPartitionOwnership>> ListOwnershipAsync(
        string fullyQualifiedNamespace,
        string eventHubName,
        string consumerGroup,
        CancellationToken cancellationToken = default)
    {
        var key = GetOwnershipKey(fullyQualifiedNamespace, eventHubName, consumerGroup);
        var entries = await _database.HashGetAllAsync(key); 
        return entries.Select(value => DeserializeOwnership(value.Value)).Where(x => x is not null)!;
    }

    public async Task<IEnumerable<EventProcessorPartitionOwnership>> ClaimOwnershipAsync(
        IEnumerable<EventProcessorPartitionOwnership> desiredOwnership,
        CancellationToken cancellationToken = default)
    {
        var results = new List<EventProcessorPartitionOwnership>();

        foreach (var ownership in desiredOwnership)
        {
            if (ownership.PartitionId is null)
            {
                continue;
            }

            var key = GetOwnershipKey(ownership.FullyQualifiedNamespace, ownership.EventHubName, ownership.ConsumerGroup);
            var currentValue = await _database.HashGetAsync(key, ownership.PartitionId);
            if (currentValue.HasValue)
            {
                var current = DeserializeOwnership(currentValue);
                if (current is not null && !string.Equals(current.OwnerIdentifier, ownership.OwnerIdentifier, StringComparison.OrdinalIgnoreCase) && !string.Equals(current.Version, ownership.Version, StringComparison.Ordinal))
                {
                    continue;
                }
            }

            var nextOwnership = new EventProcessorPartitionOwnership
            {
                FullyQualifiedNamespace = ownership.FullyQualifiedNamespace,
                EventHubName = ownership.EventHubName,
                ConsumerGroup = ownership.ConsumerGroup,
                PartitionId = ownership.PartitionId,
                OwnerIdentifier = ownership.OwnerIdentifier,
                LastModifiedTime = DateTimeOffset.UtcNow,
                Version = Guid.NewGuid().ToString(),
            };

            var serialized = JsonSerializer.Serialize(new OwnershipState(nextOwnership), SerializerOptions);
            await _database.HashSetAsync(key, nextOwnership.PartitionId, serialized);
            await _database.KeyExpireAsync(key, TimeSpan.FromSeconds(_options.OwnershipTtlSeconds));
            results.Add(nextOwnership);
        }

        return results;
    }

    public async Task<EventProcessorCheckpoint?> GetCheckpointAsync(
        string fullyQualifiedNamespace,
        string eventHubName,
        string consumerGroup,
        string partitionId,
        CancellationToken cancellationToken = default)
    {
        var key = GetCheckpointKey(fullyQualifiedNamespace, eventHubName, consumerGroup);
        var entry = await _database.HashGetAsync(key, partitionId);
        return entry.HasValue ? DeserializeCheckpoint(entry) : null;
    }

    public async Task UpdateCheckpointAsync(
        string fullyQualifiedNamespace,
        string eventHubName,
        string consumerGroup,
        string partitionId,
        string? offset,
        long? sequenceNumber,
        CancellationToken cancellationToken = default)
    {
        if (partitionId is null)
        {
            return;
        }

        var key = GetCheckpointKey(fullyQualifiedNamespace, eventHubName, consumerGroup);
        var state = new CheckpointState
        {
            FullyQualifiedNamespace = fullyQualifiedNamespace,
            EventHubName = eventHubName,
            ConsumerGroup = consumerGroup,
            PartitionId = partitionId,
            Offset = offset,
            SequenceNumber = sequenceNumber,
        };

        var serialized = JsonSerializer.Serialize(state, SerializerOptions);
        await _database.HashSetAsync(key, partitionId, serialized);
    }

    private static string GetOwnershipKey(string fullyQualifiedNamespace, string eventHubName, string consumerGroup)
        => $"{fullyQualifiedNamespace}:{eventHubName}:{consumerGroup}:ownership";

    private static string GetCheckpointKey(string fullyQualifiedNamespace, string eventHubName, string consumerGroup)
        => $"{fullyQualifiedNamespace}:{eventHubName}:{consumerGroup}:checkpoint";

    private static EventProcessorPartitionOwnership? DeserializeOwnership(RedisValue raw)
    {
        try
        {
            var state = JsonSerializer.Deserialize<OwnershipState>(raw.ToString(), SerializerOptions);
            return state is null ? null : state.ToEventProcessorPartitionOwnership();
        }
        catch
        {
            return null;
        }
    }

    private static EventProcessorCheckpoint? DeserializeCheckpoint(RedisValue raw)
    {
        try
        {
            var state = JsonSerializer.Deserialize<CheckpointState>(raw.ToString(), SerializerOptions);
            return state is null ? null : state.ToEventProcessorCheckpoint();
        }
        catch
        {
            return null;
        }
    }

    private sealed class OwnershipState
    {
        public OwnershipState() { }
        public OwnershipState(EventProcessorPartitionOwnership ownership)
        {
            FullyQualifiedNamespace = ownership.FullyQualifiedNamespace;
            EventHubName = ownership.EventHubName;
            ConsumerGroup = ownership.ConsumerGroup;
            PartitionId = ownership.PartitionId;
            OwnerIdentifier = ownership.OwnerIdentifier;
            Version = ownership.Version;
            LastModifiedTime = ownership.LastModifiedTime;
        }

        public string FullyQualifiedNamespace { get; set; } = string.Empty;
        public string EventHubName { get; set; } = string.Empty;
        public string ConsumerGroup { get; set; } = string.Empty;
        public string? PartitionId { get; set; }
        public string? OwnerIdentifier { get; set; }
        public string? Version { get; set; }
        public DateTimeOffset LastModifiedTime { get; set; }

        public EventProcessorPartitionOwnership ToEventProcessorPartitionOwnership()
        {
            return new EventProcessorPartitionOwnership
            {
                FullyQualifiedNamespace = FullyQualifiedNamespace,
                EventHubName = EventHubName,
                ConsumerGroup = ConsumerGroup,
                PartitionId = PartitionId,
                OwnerIdentifier = OwnerIdentifier,
                Version = Version,
                LastModifiedTime = LastModifiedTime,
            };
        }
    }

    private sealed class CheckpointState
    {
        public CheckpointState() { }

        public string FullyQualifiedNamespace { get; set; } = string.Empty;
        public string EventHubName { get; set; } = string.Empty;
        public string ConsumerGroup { get; set; } = string.Empty;
        public string? PartitionId { get; set; }
        public long? SequenceNumber { get; set; }
        public string? Offset { get; set; }

        public EventProcessorCheckpoint ToEventProcessorCheckpoint()
        {
            var checkpoint = new EventProcessorCheckpoint
            {
                FullyQualifiedNamespace = FullyQualifiedNamespace,
                EventHubName = EventHubName,
                ConsumerGroup = ConsumerGroup,
                PartitionId = PartitionId,
                StartingPosition = SequenceNumber.HasValue
                    ? EventPosition.FromSequenceNumber(SequenceNumber.Value, false)
                    : !string.IsNullOrWhiteSpace(Offset)
                        ? EventPosition.FromOffset(Offset, false)
                        : EventPosition.Earliest,
            };

            return checkpoint;
        }
    }
}
