using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Processor;
using Polly;
using EventHubCommon;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Azure.Storage.Blobs;
using System.Collections.Concurrent;
using System.Text.Json;
using Azure.Messaging.EventHubs.Primitives;

namespace EventHubConsumer.Services;

public sealed class EventHubConsumerBackgroundService : BackgroundService
{
    private readonly EventProcessorClient _processor;
    private readonly EventHubOptions _eventHubOptions;
    private readonly ILogger<EventHubConsumerBackgroundService> _logger;
    private readonly SemaphoreSlim _concurrencyLimiter;
    private readonly AsyncPolicy _policy;
    private readonly ICheckpointCache _localCache;
    private readonly BlobContainerClient _blobContainer;
    private readonly ConcurrentDictionary<string, int> _partitionCheckpointCounters = new();

    public EventHubConsumerBackgroundService(
        IOptions<EventHubOptions> eventHubOptions,
        ICheckpointCache localCache,
        BlobContainerClient blobContainerClient,
        ILogger<EventHubConsumerBackgroundService> logger)
    {
        _eventHubOptions = eventHubOptions.Value;
        _logger = logger;
        _concurrencyLimiter = new SemaphoreSlim(_eventHubOptions.MaxConcurrentHandlers);
        _policy = PollyPolicyFactory.CreateEventHubPolicy(logger, "EventHubConsumer");
        _localCache = localCache;
        _blobContainer = blobContainerClient;

        // Use Azure Blob storage as the authoritative checkpoint store. Redis is retained
        // as a local cache to boost performance but is not used as the primary checkpoint
        // persistence mechanism for the EventProcessorClient.
        _processor = new EventProcessorClient(
            blobContainerClient,
            _eventHubOptions.ConsumerGroup,
            _eventHubOptions.ConnectionString,
            _eventHubOptions.EventHubName,
            new EventProcessorClientOptions
            {
                PrefetchCount = _eventHubOptions.PrefetchCount,
                TrackLastEnqueuedEventProperties = true,
            });

        _processor.ProcessEventAsync += ProcessEventAsync;
        _processor.ProcessErrorAsync += ProcessErrorAsync;
        _processor.PartitionInitializingAsync += PartitionInitializingAsync;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Event Hub consumer host starting.");
        await _processor.StartProcessingAsync(stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Event Hub consumer host stopping.");
        await _processor.StopProcessingAsync(cancellationToken);
        await base.StopAsync(cancellationToken);
    }

    private async Task ProcessEventAsync(ProcessEventArgs args)
    {
        if (args.Data is null)
        {
            return;
        }

        await _concurrencyLimiter.WaitAsync(args.CancellationToken);
        try
        {
            await _policy.ExecuteAsync(async ct =>
            {
                var payload = args.Data.EventBody.ToString();
                _logger.LogInformation("Processing event from partition {PartitionId} sequence {SequenceNumber}.", args.Partition.PartitionId, args.Data.SequenceNumber);

                await ProcessPayloadAsync(payload, args.Data.Properties, ct);

                if (!ct.IsCancellationRequested)
                {
                    // Always update local Redis cache for every processed event/batch.
                    try
                    {
                        var fqns = ExtractFullyQualifiedNamespace(_eventHubOptions.ConnectionString);
                        await _localCache.UpdateCheckpointAsync(fqns, _eventHubOptions.EventHubName, _eventHubOptions.ConsumerGroup, args.Partition.PartitionId, args.Data.Offset.ToString(), args.Data.SequenceNumber, ct);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to update local cache for partition {PartitionId}.", args.Partition.PartitionId);
                    }

                    // Persist to blob every N checkpoints (default 10).
                    var count = _partitionCheckpointCounters.AddOrUpdate(args.Partition.PartitionId, 1, (k, v) => v + 1);
                    if (count % 10 == 0)
                    {
                        try
                        {
                            await args.UpdateCheckpointAsync(ct);
                            // After successful blob checkpoint, also ensure local cache reflects it.
                            var fqns = ExtractFullyQualifiedNamespace(_eventHubOptions.ConnectionString);
                            await _localCache.UpdateCheckpointAsync(fqns, _eventHubOptions.EventHubName, _eventHubOptions.ConsumerGroup, args.Partition.PartitionId, args.Data.Offset.ToString(), args.Data.SequenceNumber, ct);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Failed to persist checkpoint to blob for partition {PartitionId}.", args.Partition.PartitionId);
                        }
                    }
                }
            }, args.CancellationToken);
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Event processing canceled for partition {PartitionId}.", args.Partition.PartitionId);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process event from partition {PartitionId}.", args.Partition.PartitionId);
        }
        finally
        {
            _concurrencyLimiter.Release();
        }
    }

    private async Task PartitionInitializingAsync(PartitionInitializingEventArgs args)
    {
        try
        {
            var fqns = ExtractFullyQualifiedNamespace(_eventHubOptions.ConnectionString);
            var redisCheckpoint = await _localCache.GetCheckpointAsync(fqns, _eventHubOptions.EventHubName, _eventHubOptions.ConsumerGroup, args.PartitionId);

            if (redisCheckpoint is null)
            {
                return;
            }

            var blobCheckpoint = await TryReadBlobCheckpointAsync(fqns, _eventHubOptions.EventHubName, _eventHubOptions.ConsumerGroup, args.PartitionId);

            // If Redis appears later than blob (or blob missing), prefer Redis starting position.
            if (blobCheckpoint is null)
            {
                args.DefaultStartingPosition = redisCheckpoint.StartingPosition;
                _logger.LogInformation("Using local cache checkpoint for partition {PartitionId} (no blob checkpoint).", args.PartitionId);
                return;
            }
            var redisSeq = GetSequenceNumber(redisCheckpoint);
            var blobSeq = blobCheckpoint.SequenceNumber;

            if (redisSeq.HasValue && blobSeq.HasValue && redisSeq.Value > blobSeq.Value)
            {
                args.DefaultStartingPosition = redisCheckpoint.StartingPosition;
                _logger.LogInformation("Using local cache checkpoint for partition {PartitionId} because it's later than blob.", args.PartitionId);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to reconcile checkpoints on partition initializing for {PartitionId}.", args.PartitionId);
        }
    }

    private static long? GetSequenceNumber(EventProcessorCheckpoint? cp)
    {
        if (cp is null) return null;
        try
        {
            var prop = cp.GetType().GetProperty("StartingPosition");
            if (prop is null) return null;
            var sp = prop.GetValue(cp);
            var seqProp = sp?.GetType().GetProperty("SequenceNumber");
            if (seqProp is null) return null;
            var val = seqProp.GetValue(sp);
            if (val is long l) return l;
        }
        catch { }
        return null;
    }

    private async Task<CheckpointStateDto?> TryReadBlobCheckpointAsync(string fullyQualifiedNamespace, string eventHubName, string consumerGroup, string partitionId)
    {
        var candidates = new[]
        {
            $"{fullyQualifiedNamespace}/{eventHubName}/{consumerGroup}/{partitionId}",
            $"{fullyQualifiedNamespace}/{eventHubName}/{consumerGroup}/checkpoint/{partitionId}",
            $"{eventHubName}/{consumerGroup}/{partitionId}",
            $"checkpoint/{eventHubName}/{consumerGroup}/{partitionId}",
            $"{partitionId}"
        };

        await foreach (var blobItem in _blobContainer.GetBlobsAsync())
        {
            foreach (var cand in candidates)
            {
                if (blobItem.Name.Contains(cand, StringComparison.OrdinalIgnoreCase))
                {
                    try
                    {
                        var blob = _blobContainer.GetBlobClient(blobItem.Name);
                        var res = await blob.DownloadContentAsync();
                        var json = res.Value.Content.ToString();
                        var state = JsonSerializer.Deserialize<CheckpointStateDto>(json, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
                        if (state is null) continue;
                        return state;
                    }
                    catch
                    {
                        // ignore parsing errors and try next candidate
                    }
                }
            }
        }

        return null;
    }

    private static string ExtractFullyQualifiedNamespace(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString)) return string.Empty;
        try
        {
            var parts = connectionString.Split(';', StringSplitOptions.RemoveEmptyEntries);
            foreach (var part in parts)
            {
                var kv = part.Split('=', 2);
                if (kv.Length != 2) continue;
                if (kv[0].Trim().Equals("Endpoint", StringComparison.OrdinalIgnoreCase))
                {
                    var endpoint = kv[1].Trim();
                    if (endpoint.StartsWith("sb://", StringComparison.OrdinalIgnoreCase))
                    {
                        endpoint = endpoint.Substring(5);
                    }
                    endpoint = endpoint.TrimEnd('/');
                    return endpoint;
                }
            }
        }
        catch { }
        return string.Empty;
    }

    private sealed class CheckpointStateDto
    {
        public string FullyQualifiedNamespace { get; set; } = string.Empty;
        public string EventHubName { get; set; } = string.Empty;
        public string ConsumerGroup { get; set; } = string.Empty;
        public string? PartitionId { get; set; }
        public long? SequenceNumber { get; set; }
        public string? Offset { get; set; }

        // DTO only; conversion to EventProcessorCheckpoint is not required here.
    }

    private Task ProcessErrorAsync(ProcessErrorEventArgs args)
    {
        _logger.LogError(args.Exception, "Event processor error on partition {PartitionId}: {Operation}.", args.PartitionId, args.Operation);
        return Task.CompletedTask;
    }

    private static Task ProcessPayloadAsync(string payload, IDictionary<string, object> properties, CancellationToken cancellationToken)
    {
        // Placeholder for business processing logic. Replace with application-specific handling.
        return Task.CompletedTask;
    }
}
