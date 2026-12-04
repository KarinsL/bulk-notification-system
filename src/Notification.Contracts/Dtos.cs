namespace Notification.Contracts;

public record CreateCampaignRequest(
    string Name,
    string Title,
    string Content,
    NotificationChannel Channel,
    List<string>? Recipients);

public record CampaignDto(
    Guid Id,
    string Name,
    string Title,
    string Content,
    NotificationChannel Channel,
    CampaignStatus Status,
    int Total,
    int Pending,
    int Sent,
    int Failed,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt);
