using Microsoft.Extensions.Logging;
using Polly;
using Polly.CircuitBreaker;

namespace EventHubCommon;

public static class PollyPolicyFactory
{
    public static AsyncPolicy CreateEventHubPolicy(ILogger logger, string operationName)
    {
        var retryPolicy = Policy.Handle<Exception>()
            .WaitAndRetryAsync(
                retryCount: 3,
                sleepDurationProvider: retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)),
                onRetry: (exception, delay, retryCount, context) =>
                {
                    logger.LogWarning(exception, "Transient failure in {OperationName}, retry {RetryCount} after {Delay}.", operationName, retryCount, delay);
                });

        var circuitBreakerPolicy = Policy.Handle<Exception>()
            .CircuitBreakerAsync(
                exceptionsAllowedBeforeBreaking: 5,
                durationOfBreak: TimeSpan.FromSeconds(30),
                onBreak: (exception, duration, context) =>
                {
                    logger.LogWarning(exception, "Circuit breaker opened for {OperationName} for {Duration}.", operationName, duration);
                },
                onReset: context =>
                {
                    logger.LogInformation("Circuit breaker reset for {OperationName}.", operationName);
                },
                onHalfOpen: () =>
                {
                    logger.LogInformation("Circuit breaker half-open for {OperationName}.", operationName);
                });

        return Policy.WrapAsync(retryPolicy, circuitBreakerPolicy);
    }
}
