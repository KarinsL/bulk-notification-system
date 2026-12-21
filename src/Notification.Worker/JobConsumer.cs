using System.Text.Json;
using Notification.Contracts;
using Notification.Infrastructure.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Notification.Worker;

/// <summary>
/// Consume job từ queue notification.jobs. Nhiều tiến trình worker cùng consume một queue,
/// RabbitMQ chia job cho từng worker (competing consumers). Ack thủ công sau khi xử lý xong.
/// </summary>
public class JobConsumer(RabbitMqConnection rabbit, ILogger<JobConsumer> log) : BackgroundService
{
    readonly string _workerId = Environment.MachineName;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connection = await rabbit.GetAsync(stoppingToken);
        var ch = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await RabbitMqTopology.DeclareAsync(ch, stoppingToken);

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

        log.LogInformation("Received job {DeliveryId} of campaign {CampaignId} (attempt {Attempt})",
            job.DeliveryId, job.CampaignId, job.Attempt);
        await ch.BasicAckAsync(ea.DeliveryTag, multiple: false, ct);
    }
}
