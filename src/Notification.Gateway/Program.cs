using Notification.Gateway;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();
builder.Services.AddHealthChecks();
builder.Services.Configure<GatewayOptions>(builder.Configuration.GetSection("Gateway"));

var app = builder.Build();

app.MapGrpcService<GatewayService>();
// Kiểm tra tiến trình còn sống. Cổng này chỉ nhận HTTP/2 không TLS nên phải gọi bằng:
// curl --http2-prior-knowledge http://localhost:5090/health
app.MapHealthChecks("/health");

app.Run();
