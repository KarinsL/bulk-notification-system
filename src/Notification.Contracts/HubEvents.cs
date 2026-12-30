namespace Notification.Contracts;

/// <summary>Tên hub, tên sự kiện SignalR và nhóm theo chiến dịch, dùng chung cho server và client.</summary>
public static class HubEvents
{
    public const string HubPath = "/hubs/campaigns";

    public const string CampaignCreated = "CampaignCreated";
    public const string CampaignStarted = "CampaignStarted";
    public const string DeliveryUpdated = "DeliveryUpdated";
    public const string CampaignCompleted = "CampaignCompleted";

    public static string Group(Guid campaignId) => $"campaign-{campaignId}";
}
