using Notification.Infrastructure.Messaging;
using Notification.Worker;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMQ"));
builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddHostedService<JobConsumer>();

builder.Build().Run();
