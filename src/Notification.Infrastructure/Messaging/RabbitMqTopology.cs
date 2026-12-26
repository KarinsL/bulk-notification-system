using Notification.Contracts;
using RabbitMQ.Client;

namespace Notification.Infrastructure.Messaging;

/// <summary>
/// Khai báo queue/exchange. Cả API và Worker đều gọi (idempotent) nên không phụ thuộc
/// thứ tự khởi động; tham số phải giống hệt nhau ở mọi nơi nên đặt chung tại đây.
/// </summary>
public static class RabbitMqTopology
{
    public static async Task DeclareAsync(IChannel ch, CancellationToken ct = default)
    {
        // Job bị từ chối (nack, requeue=false) như payload hỏng sẽ chuyển sang queue chết để kiểm tra sau.
        await ch.QueueDeclareAsync(QueueNames.JobsDead, durable: true, exclusive: false, autoDelete: false,
            arguments: null, cancellationToken: ct);

        await ch.QueueDeclareAsync(QueueNames.Jobs, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = "",
                ["x-dead-letter-routing-key"] = QueueNames.JobsDead
            },
            cancellationToken: ct);

        await ch.ExchangeDeclareAsync(QueueNames.EventsExchange, ExchangeType.Fanout, durable: true,
            cancellationToken: ct);
    }
}
