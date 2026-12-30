using Notification.Gateway.Grpc;
using Notification.Infrastructure.Data;
using Notification.Infrastructure.Messaging;
using Notification.Worker;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddNotificationDb(builder.Configuration.GetConnectionString("NotificationDb"));
builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMQ"));
builder.Services.Configure<WorkerOptions>(builder.Configuration.GetSection("Worker"));
builder.Services.AddSingleton<RabbitMqConnection>();
// Worker gửi thông báo qua Notification.Gateway (gRPC), địa chỉ lấy từ cấu hình Gateway:Url.
builder.Services.AddGrpcClient<NotificationGateway.NotificationGatewayClient>(o =>
    o.Address = new Uri(builder.Configuration["Gateway:Url"] ?? "http://localhost:5090"));
builder.Services.AddSingleton<NotificationSender>();
builder.Services.AddHostedService<JobConsumer>();

builder.Build().Run();
