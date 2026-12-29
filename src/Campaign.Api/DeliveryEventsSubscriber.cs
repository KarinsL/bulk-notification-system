using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using Notification.Contracts;
using Notification.Infrastructure.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Campaign.Api;

/// <summary>
/// Subscriber của exchange notification.events: mỗi instance API có một queue tạm (exclusive)
/// bind vào fanout exchange, nhận sự kiện từ worker rồi đẩy tới client qua SignalR.
/// </summary>
public class DeliveryEventsSubscriber(
    RabbitMqConnection rabbit,
    IHubContext<CampaignHub> hub,
    ILogger<DeliveryEventsSubscriber> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connection = await rabbit.GetAsync(stoppingToken);
        var ch = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await RabbitMqTopology.DeclareAsync(ch, stoppingToken);

        var queue = await ch.QueueDeclareAsync(queue: "", durable: false, exclusive: true, autoDelete: true,
            cancellationToken: stoppingToken);
        await ch.QueueBindAsync(queue.QueueName, QueueNames.EventsExchange, routingKey: "", cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += OnEventAsync;
        await ch.BasicConsumeAsync(queue.QueueName, autoAck: true, consumer, stoppingToken);
        log.LogInformation("Subscribed to {Exchange} via {Queue}", QueueNames.EventsExchange, queue.QueueName);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    async Task OnEventAsync(object sender, BasicDeliverEventArgs ea)
    {
        if (ea.BasicProperties.Type != EventTypes.DeliveryStatusChanged)
        {
            log.LogWarning("Skip event {EventId} of unknown type {Type}", ea.BasicProperties.MessageId, ea.BasicProperties.Type);
            return;
        }
        try
        {
            var evt = JsonSerializer.Deserialize<DeliveryStatusChanged>(ea.Body.Span);
            if (evt is null) return;
            await hub.Clients.Group(HubEvents.Group(evt.CampaignId)).SendAsync(HubEvents.DeliveryUpdated, evt);
        }
        catch (Exception ex)
        {
            log.LogWarning(ex, "Cannot forward delivery event");
        }
    }
}
