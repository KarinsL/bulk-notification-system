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

        try
        {
            await ProcessAsync(ch, ea, job, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Worker đang dừng: không ack, broker sẽ giao lại job cho worker khác.
        }
        catch (Exception ex)
        {
            // Lỗi hạ tầng (VD: mất kết nối DB): chờ một chút rồi trả job về queue để xử lý lại.
            log.LogError(ex, "Error processing delivery {DeliveryId}, requeue", job.DeliveryId);
            await Task.Delay(TimeSpan.FromSeconds(5), CancellationToken.None);
            await ch.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true, CancellationToken.None);
        }
    }

    async Task ProcessAsync(IChannel ch, BasicDeliverEventArgs ea, NotificationJob job, CancellationToken ct)
    {
        // Redelivered: broker giao lại job chưa ack (worker trước chết, mất kết nối...).
        if (ea.Redelivered)
            log.LogInformation("Delivery {DeliveryId} redelivered by broker", job.DeliveryId);

        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();

        var delivery = await db.Deliveries.Include(d => d.Campaign)
            .FirstOrDefaultAsync(d => d.Id == job.DeliveryId, ct);

        // Idempotent consumer: RabbitMQ giao "ít nhất một lần" nên một job có thể đến lại
        // (worker chết trước khi ack, start bị gọi lại...). Chỉ xử lý delivery còn Pending.
        if (delivery is null || delivery.Status != DeliveryStatus.Pending)
        {
            log.LogInformation("Skip delivery {DeliveryId}: {Status}", job.DeliveryId, delivery?.Status.ToString() ?? "not found");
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

        await PublishEventAsync(ch, delivery, ct);
    }

    /// <summary>
    /// Phát sự kiện lên fanout exchange; worker không cần biết ai lắng nghe (API, thống kê...).
    /// Sự kiện chỉ phục vụ hiển thị realtime, mất một sự kiện không ảnh hưởng dữ liệu trong DB.
    /// </summary>
    async Task PublishEventAsync(IChannel ch, Delivery d, CancellationToken ct)
    {
        var evt = new DeliveryStatusChanged(d.CampaignId, d.Id, d.Recipient, d.Status, d.Attempts,
            d.LastError, _workerId, DateTimeOffset.UtcNow);
        // MessageId là EventId duy nhất của sự kiện, Type cho biết loại + phiên bản hợp đồng.
        var props = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = Guid.CreateVersion7().ToString(),
            Type = EventTypes.DeliveryStatusChanged,
            Timestamp = new AmqpTimestamp(evt.OccurredAt.ToUnixTimeSeconds()),
            CorrelationId = d.CampaignId.ToString()
        };
        await ch.BasicPublishAsync(QueueNames.EventsExchange, routingKey: "", mandatory: false, props,
            JsonSerializer.SerializeToUtf8Bytes(evt), ct);
    }
}
