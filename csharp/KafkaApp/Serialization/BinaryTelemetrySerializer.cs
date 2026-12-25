using System.Buffers.Binary;
using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;

namespace KafkaApp.Serialization;

[MessageSerializer(SerializationFormat.Binary)]
public sealed class BinaryTelemetrySerializer : IMessageSerializer<TelemetrySample>
{
    public byte[] Serialize(TelemetrySample data, SerializationContext context)
    {
        ArgumentOutOfRangeException.ThrowIfZero(data.DeviceId);
        var frame = new byte[5];
        frame[0] = data.DeviceId;
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(1), data.Spo2X10);
        frame[3] = data.HeartRate;
        frame[4] = data.Alarm ? (byte)1 : (byte)0;
        return frame;
    }

    public TelemetrySample Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull || data.Length != 5 || data[0] == 0 || data[4] > 1)
            throw new InvalidDataException("Invalid binary telemetry frame.");

        return new TelemetrySample(data[0], BinaryPrimitives.ReadUInt16BigEndian(data[1..]), data[3], data[4] == 1);
    }
}
