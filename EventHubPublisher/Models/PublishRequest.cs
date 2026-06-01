using System.Text.Json;

namespace EventHubPublisher.Models;

public sealed class PublishRequest
{
    public JsonElement Payload { get; set; }
    public string? PartitionKey { get; set; }
    public Dictionary<string, string>? Properties { get; set; }

    public byte[] GetPayloadBytes()
    {
        return JsonSerializer.SerializeToUtf8Bytes(Payload);
    }
}
