using Microsoft.AspNetCore.SignalR;
using Notification.Contracts;

namespace Campaign.Api;

/// <summary>
/// Hub đẩy sự kiện realtime cho Admin Client. Client gọi JoinCampaign để chỉ nhận
/// tiến độ của chiến dịch đang theo dõi; sự kiện tạo chiến dịch được gửi cho tất cả.
/// </summary>
public class CampaignHub(ILogger<CampaignHub> log) : Hub
{
    public async Task JoinCampaign(Guid campaignId)
    {
        await Groups.AddToGroupAsync(Context.ConnectionId, HubEvents.Group(campaignId));
        log.LogInformation("Connection {ConnectionId} joined {Group}", Context.ConnectionId, HubEvents.Group(campaignId));
    }

    public Task LeaveCampaign(Guid campaignId) =>
        Groups.RemoveFromGroupAsync(Context.ConnectionId, HubEvents.Group(campaignId));

    public override Task OnConnectedAsync()
    {
        log.LogInformation("SignalR client connected: {ConnectionId}", Context.ConnectionId);
        return base.OnConnectedAsync();
    }
}
