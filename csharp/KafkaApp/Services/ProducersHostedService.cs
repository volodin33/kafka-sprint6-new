using System.Globalization;
using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using KafkaApp.Serialization;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaApp.Services;

/// <summary>
/// Единый BackgroundService для всех продюсеров.
/// Запускает по одной задаче на каждый включённый (Enabled=true) продюсер параллельно.
/// Все задачи объединяются через Task.WhenAll и завершаются по stoppingToken.
/// </summary>
public sealed partial class ProducersHostedService(
    IReadOnlyList<ProducerOptions> producers,
    KafkaOptions kafkaOptions,
    SerializerRegistry serializerRegistry,
    ILogger<ProducersHostedService> logger)
    : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        LogProducershostedserviceStartingCountProducerSInParallel(producers.Count);

        return Task.WhenAll(producers.Select(options => RunProducerAsync(options, stoppingToken)));
    }

    private Task RunProducerAsync(ProducerOptions options, CancellationToken stoppingToken)
    {
        var serializer = serializerRegistry.Resolve(options.SerializationFormat);
        if (serializer is IMessageSerializer<TelemetrySample> telemetry)
        {
            ArgumentOutOfRangeException.ThrowIfZero(options.DeviceId);
            var key = options.DeviceId.ToString(CultureInfo.InvariantCulture);
            return PublishAsync(options, telemetry, _ => new Message<string, TelemetrySample>
            {
                Key = key,
                Value = TelemetrySample.Next(
                    options.DeviceId, options.AlarmSpo2Below, options.AlarmHeartRateBelow, options.AlarmHeartRateAbove)
            }, stoppingToken);
        }

        if (serializer is IMessageSerializer<OrderMessage> orders)
        {
            return PublishAsync(options, orders, counter => new Message<string, OrderMessage>
            {
                Key = Guid.NewGuid().ToString("N"),
                Value = new OrderMessage
                {
                    Id = counter,
                    Description = $"[{options.Name}] Test message  @ {DateTimeOffset.UtcNow:O}"
                }
            }, stoppingToken);
        }

        throw new InvalidOperationException($"No message source for '{options.SerializationFormat}'.");
    }

    private async Task PublishAsync<T>(
        ProducerOptions options,
        ISerializer<T> serializer,
        Func<int, Message<string, T>> createMessage,
        CancellationToken stoppingToken)
    {
        var producerConfig = KafkaConfigMapper.ToProducerConfig(kafkaOptions, options);
        using var producer = new ProducerBuilder<string, T>(producerConfig)
            .SetValueSerializer(serializer)
            .Build();

        logger.LogInformation("Producer '{Name}' starting. Topic={Topic}, SerializationFormat={Format}",
            options.Name, options.Topic, options.SerializationFormat);

        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(options.SendIntervalMs));
        var counter = 0;
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var message = createMessage(++counter);
                try
                {
                    var result = await producer.ProduceAsync(options.Topic, message, stoppingToken);
                    if (message.Value is TelemetrySample sample)
                    {
                        logger.LogInformation(
                            "Producer '{Name}' delivered {Topic}[{Partition}]@{Offset} Key={Key} Alarm={Alarm}",
                            options.Name, result.Topic, result.Partition.Value, result.Offset.Value, message.Key, sample.Alarm);
                    }
                    else
                    {
                        logger.LogInformation(
                            "Producer '{Name}' delivered {Topic}[{Partition}]@{Offset} Id={Id} Key={Key}",
                            options.Name, result.Topic, result.Partition.Value, result.Offset.Value, counter, message.Key);
                    }
                }
                catch (ProduceException<string, T> ex)
                {
                    logger.LogError("Producer '{Name}' failed on {Topic} Key={Key}: {Reason}",
                        options.Name, options.Topic, message.Key, ex.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug("Producer '{Name}' cancelled.", options.Name);
        }
        finally
        {
            var pending = producer.Flush(TimeSpan.FromSeconds(5));
            if (pending > 0)
                logger.LogWarning("Producer '{Name}' stopped with {Pending} requests pending", options.Name, pending);
        }
    }

    [LoggerMessage(LogLevel.Information, "ProducersHostedService: starting {Count} producer(s) in parallel.")]
    partial void LogProducershostedserviceStartingCountProducerSInParallel(int count);
}
