using Campaign.Api;
using Microsoft.EntityFrameworkCore;
using Notification.Contracts;
using Notification.Gateway.Grpc;
using Notification.Infrastructure.Data;
using Notification.Infrastructure.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddNotificationDb(builder.Configuration.GetConnectionString("NotificationDb"));
builder.Services.AddSignalR();
// gRPC client tới Notification.Gateway, địa chỉ lấy từ cấu hình Gateway:Url.
builder.Services.AddGrpcClient<NotificationGateway.NotificationGatewayClient>(o =>
    o.Address = new Uri(builder.Configuration["Gateway:Url"] ?? "http://localhost:5090"));
builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMQ"));
builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddSingleton<JobPublisher>();
builder.Services.AddHostedService<DeliveryEventsSubscriber>();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<NotificationDbContext>().Database.EnsureCreated();

app.MapGet("/", () => "Campaign API is running");
app.MapCampaignEndpoints();
app.MapGet("/contacts", async (string? group, NotificationDbContext db) =>
    await db.Contacts.AsNoTracking()
        .Where(c => group == null || c.Group == group)
        .OrderBy(c => c.Id)
        .Select(c => new ContactDto(c.Id, c.Name, c.Email, c.Phone, c.Group))
        .ToListAsync());
app.MapHub<CampaignHub>(HubEvents.HubPath);

app.Run();
