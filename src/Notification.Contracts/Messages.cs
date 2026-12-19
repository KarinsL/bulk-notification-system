namespace Notification.Contracts;

/// <summary>Tên queue/exchange dùng thống nhất giữa API (publisher) và Worker (consumer).</summary>
public static class QueueNames
{
    public const string Jobs = "notification.jobs";
    public const string JobsDead = "notification.jobs.dead";
}

/// <summary>
/// Job gửi một thông báo. Chỉ mang khóa; nội dung đọc từ DB để DB là nguồn dữ liệu duy nhất.
/// Attempt dùng để ghi log và đặt MessageId.
/// </summary>
public record NotificationJob(Guid DeliveryId, Guid CampaignId, int Attempt);
