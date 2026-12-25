using KafkaApp.Messages;

namespace KafkaApp.Serialization;

public interface IOrderMessageSerializer : IMessageSerializer<OrderMessage>
{
}
