using Confluent.Kafka;

namespace KafkaApp.Serialization;

public interface IMessageSerializer
{
}

public interface IMessageSerializer<T> : IMessageSerializer, ISerializer<T>, IDeserializer<T>
{
}
