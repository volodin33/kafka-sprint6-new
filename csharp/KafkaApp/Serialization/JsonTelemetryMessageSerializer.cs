using System.Text.Json;
using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;

namespace KafkaApp.Serialization;

[MessageSerializer(SerializationFormat.Json)]
public sealed class JsonTelemetryMessageSerializer : IMessageSerializer<TelemetryMessage>
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);

    public byte[] Serialize(TelemetryMessage data, SerializationContext context) =>
        JsonSerializer.SerializeToUtf8Bytes(data, Options);

    public TelemetryMessage Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull)
            return new TelemetryMessage();

        if (data.IsEmpty)
            throw new InvalidDataException("Empty payload is not a valid JSON message.");

        return JsonSerializer.Deserialize<TelemetryMessage>(data, Options) ?? new TelemetryMessage();
    }
}
