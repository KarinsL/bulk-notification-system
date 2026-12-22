using Grpc.Core;
using Notification.Contracts;
using Notification.Gateway.Grpc;
using Notification.Infrastructure.Data;

namespace Notification.Worker;

/// <param name="Transient">true: lỗi tạm thời, thử lại có thể thành công; false: lỗi vĩnh viễn (địa chỉ sai).</param>
public record SendResult(bool Success, bool Transient, string? Error);

/// <summary>
/// Gửi thông báo qua Notification.Gateway (gRPC) và đổi status code gRPC thành kết quả gửi:
/// INVALID_ARGUMENT là lỗi vĩnh viễn, các lỗi khác (UNAVAILABLE, DEADLINE_EXCEEDED...) là lỗi tạm thời.
/// </summary>
public class NotificationSender(NotificationGateway.NotificationGatewayClient gateway, IConfiguration config)
{
    readonly TimeSpan _timeout = TimeSpan.FromSeconds(config.GetValue("Gateway:TimeoutSeconds", 10));

    public async Task<SendResult> SendAsync(Delivery d, CancellationToken ct)
    {
        try
        {
            await gateway.SendAsync(new SendRequest
            {
                Channel = d.Campaign!.Channel == NotificationChannel.Sms ? Channel.Sms : Channel.Email,
                Recipient = d.Recipient,
                Title = d.Campaign.Title,
                Content = d.Campaign.Content,
                Reference = d.Id.ToString()
            }, headers: new Metadata { { "x-correlation-id", d.CampaignId.ToString() } },
               deadline: DateTime.UtcNow.Add(_timeout), cancellationToken: ct);
            return new(true, false, null);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.InvalidArgument)
        {
            return new(false, false, ex.Status.Detail);
        }
        catch (RpcException ex)
        {
            return new(false, true, $"Gateway lỗi tạm thời ({ex.StatusCode}): {ex.Status.Detail}");
        }
    }
}
