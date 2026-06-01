using EventHubPublisher.Models;
using EventHubPublisher.Services;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc;

namespace EventHubPublisher.Controllers;

[ApiController]
[Route("api/[controller]")]
public sealed class PublishController : ControllerBase
{
    private readonly EventHubPublisherQueue _queue;

    public PublishController(EventHubPublisherQueue queue)
    {
        _queue = queue;
    }

    [HttpPost]
    public async Task<IActionResult> PostAsync([FromBody] PublishRequest request)
    {
        if (request.Payload.ValueKind == JsonValueKind.Undefined)
        {
            return BadRequest(new { error = "Payload is required." });
        }

        await _queue.EnqueueAsync(request, HttpContext.RequestAborted);
        return Accepted(new { status = "queued" });
    }
}
