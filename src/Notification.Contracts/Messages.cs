namespace Notification.Contracts;

/// <summary>Tên queue/exchange dùng thống nhất giữa API (publisher) và Worker (consumer).</summary>
public static class QueueNames
{
    public const string Jobs = "notification.jobs";
    public const string JobsDead = "notification.jobs.dead";

    /// <summary>Fanout exchange phát sự kiện trạng thái gửi cho mọi subscriber (pub/sub).</summary>
    public const string EventsExchange = "notification.events";
}

/// <summary>
/// Job gửi một thông báo. Chỉ mang khóa; nội dung đọc từ DB để DB là nguồn dữ liệu duy nhất.
/// Attempt dùng để ghi log và đặt MessageId.
/// </summary>
public record NotificationJob(Guid DeliveryId, Guid CampaignId, int Attempt);

/// <summary>Sự kiện worker phát ra sau mỗi lần xử lý một delivery.</summary>
public record DeliveryStatusChanged(
    Guid CampaignId,
    Guid DeliveryId,
    string Recipient,
    DeliveryStatus Status,
    int Attempts,
    string? Error,
    string WorkerId,
    DateTimeOffset OccurredAt);

/// <summary>
/// Loại sự kiện (kèm phiên bản) đặt vào thuộc tính AMQP "type" của message. Khi đổi cấu trúc
/// sự kiện thì tăng phiên bản; subscriber bỏ qua loại không biết thay vì đọc sai dữ liệu.
/// </summary>
public static class EventTypes
{
    public const string DeliveryStatusChanged = "delivery.status-changed.v1";
}