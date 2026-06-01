# Event Hubs Architecture Plan

## Overview
Build two C#/.NET services in the `EventHubs` workspace with business-level performance, fault handling, and concurrency.

- `EventHubPublisher` sends events to Azure Event Hubs
- `EventHubConsumer` consumes events from Azure Event Hubs
- `Redis` is used for consumer checkpoint persistence
 - `EventHubConsumer` consumes events from Azure Event Hubs
 - `Azure Blob Storage` is the authoritative checkpoint persistence; `Redis` is used only as a local cache to boost performance
- The design targets a multi-instance Azure Web API deployment

## Solution Structure
Create a new .NET solution containing at least these projects:

- `EventHubPublisher` (Web API or worker-hosted service)
- `EventHubConsumer` (Web API or background service hosted in Azure Web Apps)
- `EventHubCommon` (shared library for configuration, logging, retry, telemetry, and models)

Recommended folder layout:

- `EventHubs/Publisher/`
- `EventHubs/Consumer/`
- `EventHubs/MD/plan.md`
- `EventHubs/Common/` (optional shared library)

## Common Design Principles

### Configuration
Centralize options for:

- Event Hubs connection strings
- Event hub names, consumer group, and partition settings
- Redis connection and checkpoint keys
- batching, concurrency, and retry limits
- telemetry and logging settings

### Logging & Telemetry
Use `Microsoft.Extensions.Logging` and add metrics for:

- send/receive throughput
- event latency
- batch size and queue backlog
- retry counts and failure rates
- Redis checkpoint latency and health

### Fault Handling
Implement fault handling with:

- transient retry policies and exponential backoff using Polly
- error classification: transient vs permanent
- circuit breaker or throttling guardrails via Polly policies
- graceful shutdown via `CancellationToken`

## Publisher Design

### Core behavior

- Use `Azure.Messaging.EventHubs.EventHubProducerClient`
- Send asynchronously with batching using `EventDataBatch`
- Use `PartitionKey` when partition affinity is required
- Flush batches by size and by timeout to maximize throughput

### Performance and reliability

- Configure a bounded send queue for backpressure
- Use a configurable maximum number of concurrent send operations
- Use the Task Parallel Library (TPL) to maximize CPU and IO utilization for asynchronous send and batch processing
- Apply `EventHubProducerClientOptions` retry policy and integrate Polly policies for fine-grained retry and circuit breaking
- Include metrics for queue length, batch count, send duration, and retries

### Fault handling

- Retry transient failures using exponential backoff
- Treat unrecoverable publish failures as operational alerts
- Optionally persist failed events for replay if Event Hubs is unavailable for extended periods

## Consumer Design

### Core behavior

- Use `Azure.Messaging.EventHubs.Processor.EventProcessorClient`
- Use `Azure Blob Storage` for durable checkpoint and ownership persistence (default)
- Retain `Redis` as a local/edge cache to accelerate checkpoint/ownership reads and reduce storage round-trips; Redis must not be the authoritative source
 - Support a local Redis instance for development and temporary testing

### Concurrency and scaling

- Configure prefetch count and maximum concurrent event handlers
- Allow multiple instances to run concurrently in Azure Web API hosting
- Use the Task Parallel Library (TPL) to maximize resource utilization for event dispatch, I/O waits, and CPU-bound processing
- Use Event Hubs built-in load balancing across partitions
- Ensure configuration supports identical event log handling across instances by using shared consumer group settings and Redis checkpoint state to prevent duplicate processing


### Processing and checkpointing

- Process events in a scoped DI pipeline per message or batch
- Add event-level retry with a bounded number of attempts
- Support poison message handling and error continuation
-- Checkpoint after successful processing, with optional manual checkpoint control
-- Persist checkpoints and ownership to Azure Blob Storage by default; use Redis as a fast local cache to reduce checkpoint lookup latency and improve throughput. Design cache invalidation around ownership TTL and blob updates.

### Checkpoint persistence and cache

- Store partition ownership and checkpoint offsets in Azure Blob Storage as the primary source of truth
- Use Redis as a local cache to accelerate reads and reduce blob storage I/O. Cache entries should honor a TTL and be refreshed from blob storage when ownership changes are detected.
- Add health checks and telemetry for both Blob Storage and Redis connectivity
- Design the checkpoint flow so Redis failures fall back to Blob Storage and do not break processing

## Deployment and Hosting

- Deploy as multi-instance Azure Web API services supporting horizontal scaling
- Ensure stateless event processing logic with Redis-backed checkpoint state
- Use environment-specific configuration for Event Hubs and Redis endpoints
- Support local development with a temporary Redis instance and mock/separate test Event Hub settings
- Distinguish per-instance configuration only for hosting and connection settings; keep event-processing configuration consistent so all instances can handle the same event log type without conflicting checkpoints or duplicate processing

## Verification and Testing

### Unit tests

- configuration parsing and default settings
- publisher batching and queue behavior
- retry policy behavior for transient failures
- Redis checkpoint store operations and edge cases

### Integration tests

- publisher send and consumer receive flows against a test Event Hub
- Redis-backed checkpoint persistence and recovery
- multi-instance behavior and partition rebalancing

### Performance validation

- measure throughput under high send load
- validate consumer concurrency and processing latency
- test failure scenarios such as transient network faults and Redis outages

## Next steps

1. Create the .NET solution and individual projects.
2. Implement shared configuration, logging, retry, and telemetry.
3. Build the publisher and consumer services with Redis checkpointing.
4. Add test coverage and run integration/validation scenarios.
5. Tune batch sizes, concurrency, and fault-handling thresholds based on performance targets.
