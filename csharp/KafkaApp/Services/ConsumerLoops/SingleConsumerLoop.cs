using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using Microsoft.Extensions.Logging;

namespace KafkaApp.Services.ConsumerLoops;

/// <summary>
/// Последовательная обработка сообщений консюмером (ReadMode.Single)
/// </summary>
public sealed class SingleConsumerLoop(ILogger logger)
{
    public void Run(
        IConsumer<string, TelemetryMessage> consumer,
        ConsumerOptions options,
        CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumeResult = consumer.Consume(stoppingToken);

                logger.LogInformation(
                    "Consumer '{Name}' received {Topic}[{Partition}]@{Offset} Key={Key} DeviceId={DeviceId} Spo2={Spo2} HeartRate={HeartRate} DeviceAlarm={DeviceAlarm} TsMs={TsMs}",
                    options.Name,
                    consumeResult.Topic,
                    consumeResult.Partition.Value,
                    consumeResult.Offset.Value,
                    consumeResult.Message.Key,
                    consumeResult.Message.Value.DeviceId,
                    consumeResult.Message.Value.Spo2,
                    consumeResult.Message.Value.HeartRate,
                    consumeResult.Message.Value.DeviceAlarm,
                    consumeResult.Message.Value.TsMs);

                if (options.CommitMode == CommitMode.Manual)
                {
                    consumer.Commit(consumeResult);
                    logger.LogInformation(
                        "Consumer '{Name}' committed {Topic}[{Partition}]@{Offset}",
                        options.Name,
                        consumeResult.Topic,
                        consumeResult.Partition.Value,
                        consumeResult.Offset.Value);
                }
            }
            catch (ConsumeException ex) when (ex.Error.Code is not (ErrorCode.TopicAuthorizationFailed or ErrorCode.GroupAuthorizationFailed))
            {
                logger.LogError(ex,
                    "Consumer '{Name}' consume error: {Reason}",
                    options.Name, ex.Error.Reason);
            }
        }
    }
}
