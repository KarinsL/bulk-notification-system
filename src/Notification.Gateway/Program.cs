using Notification.Gateway;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();
builder.Services.Configure<GatewayOptions>(builder.Configuration.GetSection("Gateway"));

var app = builder.Build();

app.MapGrpcService<GatewayService>();

app.Run();
