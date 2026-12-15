using System.Net.Mail;
using Grpc.Core;
using Microsoft.Extensions.Options;
using Notification.Gateway.Grpc;

namespace Notification.Gateway;

public class GatewayOptions
{
    /// <summary>Tỉ lệ lỗi tạm thời giả lập (0..1) của nhà cung cấp gửi thông báo.</summary>
    public double FailureRate { get; set; } = 0.2;
    public int MinSendDelayMs { get; set; } = 300;
    public int MaxSendDelayMs { get; set; } = 1000;
}

/// <summary>
/// Cổng gửi thông báo Email/SMS, các dịch vụ khác gọi qua gRPC.
/// Giả lập nhà cung cấp: có độ trễ, lỗi vĩnh viễn khi địa chỉ sai định dạng (INVALID_ARGUMENT)
/// và lỗi tạm thời ngẫu nhiên theo FailureRate (UNAVAILABLE, bên gọi có thể thử lại).
/// Giới hạn: chưa gửi thật; thay phần giả lập bằng SMTP/SMS provider khi cần.
/// </summary>
public class GatewayService(IOptions<GatewayOptions> options, ILogger<GatewayService> log)
    : NotificationGateway.NotificationGatewayBase
{
    public override async Task<SendReply> Send(SendRequest request, ServerCallContext context)
    {
        // Metadata x-correlation-id (Id chiến dịch) là thông tin phụ trợ để đối chiếu log, không thuộc nghiệp vụ.
        using var _ = log.BeginScope("Corr:{CorrelationId} Ref:{Reference}",
            context.RequestHeaders.GetValue("x-correlation-id"), request.Reference);
        if (request.Channel == Channel.Unspecified)
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Thiếu kênh gửi (channel)"));

        var o = options.Value;
        // Bên gọi hủy hoặc hết deadline thì context.CancellationToken bị hủy, dừng giả lập luôn.
        await Task.Delay(Random.Shared.Next(o.MinSendDelayMs, o.MaxSendDelayMs), context.CancellationToken);

        if (!IsValidAddress(request.Channel, request.Recipient))
        {
            var error = request.Channel == Channel.Email ? "Địa chỉ email không hợp lệ" : "Số điện thoại không hợp lệ";
            log.LogWarning("[{Channel}] -> {Recipient}: {Error}", request.Channel, request.Recipient, error);
            throw new RpcException(new Status(StatusCode.InvalidArgument, error));
        }

        if (Random.Shared.NextDouble() < o.FailureRate)
        {
            log.LogWarning("[{Channel}] -> {Recipient}: provider unavailable (simulated)", request.Channel, request.Recipient);
            throw new RpcException(new Status(StatusCode.Unavailable, "Nhà cung cấp tạm thời không phản hồi (giả lập)"));
        }

        log.LogInformation("[{Channel}] -> {Recipient}: {Title}", request.Channel, request.Recipient, request.Title);
        return new SendReply
        {
            ProviderMessageId = Guid.NewGuid().ToString("N"),
            AcceptedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };
    }

    static bool IsValidAddress(Channel channel, string recipient) => channel switch
    {
        Channel.Email => MailAddress.TryCreate(recipient, out var m) && m.Host.Contains('.'),
        Channel.Sms => recipient.Length is >= 9 and <= 15 && recipient.All(char.IsDigit),
        _ => false
    };
}
