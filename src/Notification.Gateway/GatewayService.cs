using Grpc.Core;
using Notification.Gateway.Grpc;

namespace Notification.Gateway;

/// <summary>Cổng gửi thông báo Email/SMS, các dịch vụ khác gọi qua gRPC.</summary>
public class GatewayService(ILogger<GatewayService> log) : NotificationGateway.NotificationGatewayBase
{
    public override Task<SendReply> Send(SendRequest request, ServerCallContext context)
    {
        log.LogInformation("[{Channel}] -> {Recipient}: {Title}", request.Channel, request.Recipient, request.Title);
        return Task.FromResult(new SendReply
        {
            ProviderMessageId = Guid.NewGuid().ToString("N"),
            AcceptedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        });
    }
}
