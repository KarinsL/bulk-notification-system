using System.Text.Json;
using Notification.Contracts;
using Notification.Infrastructure.Messaging;
using RabbitMQ.Client;

namespace Campaign.Api;

/// <summary>Publish job vào RabbitMQ, chờ broker xác nhận (publisher confirms) để không mất job âm thầm.</summary>
public class JobPublisher(RabbitMqConnection rabbit, ILogger<JobPublisher> log)
{
    const int BatchSize = 100;

    public async Task PublishAsync(IReadOnlyList<NotificationJob> jobs, CancellationToken ct = default)
    {
        var connection = await rabbit.GetAsync(ct);
        await using var ch = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
        await RabbitMqTopology.DeclareAsync(ch, ct);

        // Gửi theo lô, mỗi lô chờ đủ xác nhận rồi mới gửi tiếp.
        foreach (var batch in jobs.Chunk(BatchSize))
        {
            var pending = new List<ValueTask>(batch.Length);
            foreach (var job in batch)
            {
                var props = new BasicProperties
                {
                    ContentType = "application/json",
                    Persistent = true,
                    MessageId = $"{job.DeliveryId}:{job.Attempt}",
                    CorrelationId = job.CampaignId.ToString()
                };
                pending.Add(ch.BasicPublishAsync(string.Empty, QueueNames.Jobs, mandatory: true, props,
                    JsonSerializer.SerializeToUtf8Bytes(job), ct));
            }
            foreach (var p in pending) await p;
        }
        log.LogInformation("Published {Count} jobs to {Queue}", jobs.Count, QueueNames.Jobs);
    }
}
