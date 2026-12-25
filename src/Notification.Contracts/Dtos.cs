namespace Notification.Contracts;

public record CreateCampaignRequest(
    string Name,
    string Title,
    string Content,
    NotificationChannel Channel,
    List<string>? Recipients,
    List<string>? Groups);

public record RetryResult(int Requeued);

public record PagedResult<T>(List<T> Items, int Page, int PageSize, int TotalCount);

public record ContactDto(int Id, string Name, string Email, string Phone, string Group);

public record TestSendRequest(string Recipient);

public record TestSendResult(string Recipient, string ProviderMessageId);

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

public record DeliveryDto(
    Guid Id,
    string Recipient,
    string? RecipientName,
    DeliveryStatus Status,
    int Attempts,
    string? LastError,
    string? ProcessedBy,
    DateTimeOffset? SentAt,
    DateTimeOffset UpdatedAt);
