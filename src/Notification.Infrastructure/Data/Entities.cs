using Notification.Contracts;

namespace Notification.Infrastructure.Data;

/// <summary>Chiến dịch thông báo: nội dung chung gửi đến nhiều người nhận.</summary>
public class Campaign
{
    public Guid Id { get; set; }
    public required string Name { get; set; }
    public required string Title { get; set; }
    public required string Content { get; set; }
    public NotificationChannel Channel { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? StartedAt { get; set; }
    public List<Delivery> Deliveries { get; set; } = [];
}

/// <summary>Một job gửi: một người nhận của một chiến dịch và trạng thái gửi.</summary>
public class Delivery
{
    public Guid Id { get; set; }
    public Guid CampaignId { get; set; }
    public Campaign? Campaign { get; set; }
    public required string Recipient { get; set; }
    public string? RecipientName { get; set; }
    public DeliveryStatus Status { get; set; } = DeliveryStatus.Pending;
    public int Attempts { get; set; }
    public string? LastError { get; set; }
    public string? ProcessedBy { get; set; }
    public DateTimeOffset? SentAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>Danh bạ có sẵn để chọn người nhận theo nhóm.</summary>
public class Contact
{
    public int Id { get; set; }
    public required string Name { get; set; }
    public required string Email { get; set; }
    public required string Phone { get; set; }
    public required string Group { get; set; }
}
