using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using Microsoft.Extensions.Logging;

namespace KafkaApp.Services.ConsumerLoops;

/// <summary>
/// Пакетная обработка сообщений консюмером (ReadMode.Batch).
/// </summary>
public sealed class BatchConsumerLoop(ILogger logger)
{
    public void Run(
        IConsumer<string, TelemetryMessage> consumer,
        ConsumerOptions options,
        CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var batch = CollectBatch(consumer, options, stoppingToken);
            if (batch.Count > 0)
                FlushBatch(consumer, options, batch);
        }
    }

    private List<ConsumeResult<string, TelemetryMessage>> CollectBatch(
        IConsumer<string, TelemetryMessage> consumer,
        ConsumerOptions options,
        CancellationToken stoppingToken)
    {
        var batch = new List<ConsumeResult<string, TelemetryMessage>>(options.BatchSize);

        try
        {
            batch.Add(consumer.Consume(stoppingToken));
            var deadline = DateTime.UtcNow.AddMilliseconds(options.BatchTimeoutMs);

            while (batch.Count < options.BatchSize && !stoppingToken.IsCancellationRequested)
            {
                var remaining = deadline - DateTime.UtcNow;
                if (remaining <= TimeSpan.Zero)
                    break;

                // Poll in short intervals so Ctrl+C can interrupt a partially filled batch.
                var result = consumer.Consume(TimeSpan.FromMilliseconds(Math.Min(remaining.TotalMilliseconds, 250)));
                if (result is null)
                    continue;

                batch.Add(result);
            }
        }
        catch (ConsumeException ex) when (ex.Error.Code is not (ErrorCode.TopicAuthorizationFailed or ErrorCode.GroupAuthorizationFailed))
        {
            logger.LogError(ex, "Consumer '{Name}' consume error: {Reason}", options.Name, ex.Error.Reason);
        }

        return batch;
    }

    private void FlushBatch(
        IConsumer<string, TelemetryMessage> consumer,
        ConsumerOptions options,
        List<ConsumeResult<string, TelemetryMessage>> batch)
    {
        foreach (var r in batch)
            logger.LogInformation(
                "Consumer '{Name}' received {Topic}[{Partition}]@{Offset} Key={Key} DeviceId={DeviceId} Spo2={Spo2} HeartRate={HeartRate} DeviceAlarm={DeviceAlarm} TsMs={TsMs}",
                options.Name, r.Topic, r.Partition.Value, r.Offset.Value, r.Message.Key,
                r.Message.Value.DeviceId, r.Message.Value.Spo2, r.Message.Value.HeartRate,
                r.Message.Value.DeviceAlarm, r.Message.Value.TsMs);

        if (options.CommitMode == CommitMode.Manual)
        {
            consumer.Commit();
            logger.LogInformation("Consumer '{Name}' committed batch size: {Count}", options.Name, batch.Count);
        }
    }
}
