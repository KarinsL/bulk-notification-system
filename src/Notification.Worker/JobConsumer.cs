using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Notification.Contracts;
using Notification.Infrastructure.Data;
using Notification.Infrastructure.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Notification.Worker;

/// <summary>
/// Consume job từ queue notification.jobs. Nhiều tiến trình worker cùng consume một queue,
/// RabbitMQ chia job cho từng worker (competing consumers). Ack thủ công sau khi đã ghi kết quả vào DB.
/// </summary>
public class JobConsumer(
    RabbitMqConnection rabbit,
    IServiceScopeFactory scopes,
    NotificationSender sender,
    IOptions<WorkerOptions> options,
    ILogger<JobConsumer> log) : BackgroundService
{
    readonly string _workerId = Environment.MachineName;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connection = await rabbit.GetAsync(stoppingToken);
        var ch = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await RabbitMqTopology.DeclareAsync(ch, stoppingToken);

        // Giới hạn số job chưa ack mỗi worker giữ để job được chia đều cho nhiều worker
        // thay vì một worker nhận hết (fair dispatch).
        await ch.BasicQosAsync(prefetchSize: 0, prefetchCount: options.Value.PrefetchCount, global: false, stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += (_, ea) => HandleAsync(ch, ea, stoppingToken);
        await ch.BasicConsumeAsync(QueueNames.Jobs, autoAck: false, consumer, stoppingToken);
        log.LogInformation("Worker {WorkerId} is consuming {Queue}", _workerId, QueueNames.Jobs);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    async Task HandleAsync(IChannel ch, BasicDeliverEventArgs ea, CancellationToken ct)
    {
        NotificationJob? job = null;
        try
        {
            job = JsonSerializer.Deserialize<NotificationJob>(ea.Body.Span);
        }
        catch (JsonException ex)
        {
            log.LogError(ex, "Invalid job payload");
        }

        // JSON đúng cú pháp chưa chắc đúng hợp đồng: thiếu DeliveryId (VD: "{}") cũng coi là hỏng.
        if (job is null || job.DeliveryId == Guid.Empty)
        {
            // Payload hỏng: không requeue (sẽ lặp vô hạn), chuyển sang dead-letter queue.
            await ch.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, ct);
            return;
        }

        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();

        var delivery = await db.Deliveries.Include(d => d.Campaign)
            .FirstOrDefaultAsync(d => d.Id == job.DeliveryId, ct);
        if (delivery is null)
        {
            log.LogWarning("Delivery {DeliveryId} not found, drop job", job.DeliveryId);
            await ch.BasicAckAsync(ea.DeliveryTag, multiple: false, ct);
            return;
        }

        delivery.Attempts++;
        var result = await sender.SendAsync(delivery, ct);

        delivery.ProcessedBy = _workerId;
        delivery.UpdatedAt = DateTimeOffset.UtcNow;
        if (result.Success)
        {
            delivery.Status = DeliveryStatus.Sent;
            delivery.SentAt = delivery.UpdatedAt;
            delivery.LastError = null;
        }
        else
        {
            delivery.Status = DeliveryStatus.Failed;
            delivery.LastError = result.Error;
        }
        await db.SaveChangesAsync(ct);

        // Chỉ ack khi kết quả đã được lưu: worker chết giữa chừng thì job được giao lại.
        await ch.BasicAckAsync(ea.DeliveryTag, multiple: false, ct);
        log.LogInformation("Delivery {DeliveryId} -> {Recipient}: {Status} {Error}",
            delivery.Id, delivery.Recipient, delivery.Status, delivery.LastError);
    }
}
