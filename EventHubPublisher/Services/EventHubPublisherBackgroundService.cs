using System.Threading.Channels;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using EventHubCommon;
using EventHubPublisher.Models;
using Microsoft.Extensions.Options;
using Polly;

namespace EventHubPublisher.Services;

public sealed class EventHubPublisherQueue
{
    private readonly Channel<PublishRequest> _channel;
    private readonly PublisherOptions _options;

    public EventHubPublisherQueue(IOptions<PublisherOptions> options)
    {
        _options = options.Value;
        var channelOptions = new BoundedChannelOptions(_options.SendQueueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false,
        };

        _channel = Channel.CreateBounded<PublishRequest>(channelOptions);
    }

    public ValueTask EnqueueAsync(PublishRequest request, CancellationToken cancellationToken)
    {
        return _channel.Writer.WriteAsync(request, cancellationToken);
    }

    public async ValueTask<List<PublishRequest>> ReadBatchAsync(CancellationToken cancellationToken)
    {
        var batch = new List<PublishRequest>();
        if (!await _channel.Reader.WaitToReadAsync(cancellationToken))
        {
            return batch;
        }

        if (_channel.Reader.TryRead(out var first))
        {
            batch.Add(first);
        }
        else
        {
            batch.Add(await _channel.Reader.ReadAsync(cancellationToken));
        }

        var flushDeadline = DateTime.UtcNow.AddSeconds(_options.SendBatchFlushIntervalSeconds);
        while (batch.Count < _options.MaxBatchSize && DateTime.UtcNow < flushDeadline)
        {
            if (_channel.Reader.TryRead(out var next))
            {
                batch.Add(next);
                continue;
            }

            var waitTask = _channel.Reader.WaitToReadAsync(cancellationToken).AsTask();
            var delayTask = Task.Delay(flushDeadline - DateTime.UtcNow, cancellationToken);
            var completed = await Task.WhenAny(waitTask, delayTask);
            if (completed == delayTask)
            {
                break;
            }

            if (!await waitTask)
            {
                break;
            }
        }

        return batch;
    }
}

public sealed class EventHubPublisherBackgroundService : BackgroundService
{
    private readonly EventHubProducerClient _producer;
    private readonly EventHubPublisherQueue _queue;
    private readonly ILogger<EventHubPublisherBackgroundService> _logger;
    private readonly PublisherOptions _options;
    private readonly AsyncPolicy _policy;

    public EventHubPublisherBackgroundService(
        IOptions<EventHubOptions> options,
        IOptions<PublisherOptions> publisherOptions,
        EventHubPublisherQueue queue,
        ILogger<EventHubPublisherBackgroundService> logger)
    {
        var eventHubOptions = options.Value;
        _options = publisherOptions.Value;
        _queue = queue;
        _logger = logger;
        _producer = new EventHubProducerClient(eventHubOptions.ConnectionString, eventHubOptions.EventHubName);
        _policy = PollyPolicyFactory.CreateEventHubPolicy(logger, "EventHubPublisher");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Event Hub publisher background service starting.");

        var workers = Enumerable.Range(0, Math.Max(1, _options.SendConcurrency))
            .Select(_ => Task.Run(() => WorkerAsync(stoppingToken), stoppingToken))
            .ToArray();

        await Task.WhenAll(workers);
    }

    private async Task WorkerAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var batchItems = await _queue.ReadBatchAsync(stoppingToken);
                if (batchItems.Count == 0)
                {
                    continue;
                }

                var grouped = batchItems.GroupBy(item => item.PartitionKey).Where(g => g.Key != null).Cast<IGrouping<string, PublishRequest>>().ToList();
                foreach (var group in grouped)
                {
                    await SendGroupAsync(group, stoppingToken);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Publisher worker encountered an unrecoverable error.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task SendGroupAsync(IGrouping<string, PublishRequest> group, CancellationToken cancellationToken)
    {
        var partitionKey = group.Key;
        var batchOptions = new CreateBatchOptions();
        if (!string.IsNullOrWhiteSpace(partitionKey))
        {
            batchOptions.PartitionKey = partitionKey;
        }

        using var eventBatch = await _policy.ExecuteAsync(async (CancellationToken ct) => await _producer.CreateBatchAsync(batchOptions, ct), cancellationToken);

        foreach (var request in group)
        {
            var eventData = new EventData(request.GetPayloadBytes());
            if (request.Properties is not null)
            {
                foreach (var pair in request.Properties)
                {
                    eventData.Properties[pair.Key] = pair.Value;
                }
            }

            if (!eventBatch.TryAdd(eventData))
            {
                if (eventBatch.Count == 0)
                {
                    _logger.LogWarning("Single event is too large to be sent to Event Hubs and will be dropped.");
                    continue;
                }

                await _policy.ExecuteAsync(async (CancellationToken ct) => await _producer.SendAsync(eventBatch, ct), cancellationToken);
                eventBatch.Dispose();

                using var nextBatch = await _policy.ExecuteAsync(async (CancellationToken ct) => await _producer.CreateBatchAsync(batchOptions, ct), cancellationToken);
                if (!nextBatch.TryAdd(eventData))
                {
                    _logger.LogError("Payload exceeds the maximum batch size and cannot be sent.");
                    continue;
                }
            }
        }

        if (eventBatch.Count > 0)
        {
            await _policy.ExecuteAsync(async (CancellationToken ct) => await _producer.SendAsync(eventBatch, ct), cancellationToken);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Event Hub publisher background service stopping.");
        await _producer.DisposeAsync();
        await base.StopAsync(cancellationToken);
    }
}
