using Grpc.Core;
using Microsoft.AspNetCore.SignalR;
using Microsoft.EntityFrameworkCore;
using Notification.Contracts;
using Notification.Gateway.Grpc;
using Notification.Infrastructure.Data;
using CampaignEntity = Notification.Infrastructure.Data.Campaign;

namespace Campaign.Api;

public static class CampaignEndpoints
{
    const int MaxRecipients = 10_000;

    public static void MapCampaignEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/campaigns");
        group.MapPost("/", CreateCampaign);
        group.MapGet("/", async (NotificationDbContext db) => await QueryCampaigns(db));
        group.MapGet("/{id:guid}", GetCampaign);
        group.MapPost("/{id:guid}/test-send", TestSend);
        group.MapGet("/{id:guid}/deliveries", GetDeliveries);
        group.MapPost("/{id:guid}/start", StartCampaign);
        group.MapPost("/{id:guid}/retry-failed", RetryFailed);
    }

    /// <summary>
    /// Chạy lại các job Failed: đưa delivery về Pending (reset số lần thử) rồi publish lại job.
    /// Đổi trạng thái trước khi publish để worker không bỏ qua job (worker chỉ xử lý Pending).
    /// </summary>
    static async Task<IResult> RetryFailed(Guid id, NotificationDbContext db, JobPublisher publisher,
        ILogger<Program> log, CancellationToken ct)
    {
        var campaign = await db.Campaigns.AsNoTracking().FirstOrDefaultAsync(c => c.Id == id, ct);
        if (campaign is null) return Results.NotFound();
        if (campaign.StartedAt is null)
            return Results.Problem(statusCode: StatusCodes.Status409Conflict, detail: "Chiến dịch chưa bắt đầu gửi.");

        var failed = await db.Deliveries
            .Where(d => d.CampaignId == id && d.Status == DeliveryStatus.Failed)
            .ToListAsync(ct);
        if (failed.Count == 0) return Results.Ok(new RetryResult(0));

        foreach (var d in failed)
        {
            d.Status = DeliveryStatus.Pending;
            d.Attempts = 0;
            d.UpdatedAt = DateTimeOffset.UtcNow;
        }
        await db.SaveChangesAsync(ct);

        var ids = failed.Select(d => d.Id).ToList();
        try
        {
            await publisher.PublishAsync(ids.Select(x => new NotificationJob(x, id, 1)).ToList(), ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            log.LogError(ex, "Cannot requeue failed jobs of campaign {CampaignId}", id);
            await db.Deliveries.Where(d => ids.Contains(d.Id))
                .ExecuteUpdateAsync(s => s.SetProperty(d => d.Status, DeliveryStatus.Failed), CancellationToken.None);
            return Results.Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                detail: "Không gửi được job vào RabbitMQ, vui lòng thử lại sau.");
        }

        log.LogInformation("Requeued {Count} failed jobs of campaign {CampaignId}", ids.Count, id);
        return Results.Accepted($"/campaigns/{id}", new RetryResult(ids.Count));
    }

    static async Task<IResult> StartCampaign(Guid id, NotificationDbContext db, JobPublisher publisher,
        IHubContext<CampaignHub> hub, ILogger<Program> log, CancellationToken ct)
    {
        // Đánh dấu bắt đầu bằng một câu UPDATE có điều kiện: hai request start đồng thời
        // chỉ một request thắng, tránh publish job hai lần.
        var claimed = await db.Campaigns
            .Where(c => c.Id == id && c.StartedAt == null)
            .ExecuteUpdateAsync(s => s.SetProperty(c => c.StartedAt, DateTimeOffset.UtcNow), ct);
        if (claimed == 0)
            return await db.Campaigns.AnyAsync(c => c.Id == id, ct)
                ? Results.Problem(statusCode: StatusCodes.Status409Conflict, detail: "Chiến dịch đã được bắt đầu trước đó.")
                : Results.NotFound();

        var jobs = await db.Deliveries
            .Where(d => d.CampaignId == id && d.Status == DeliveryStatus.Pending)
            .Select(d => new NotificationJob(d.Id, d.CampaignId, 1))
            .ToListAsync(ct);
        try
        {
            await publisher.PublishAsync(jobs, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Broker không sẵn sàng: trả chiến dịch về Draft để có thể bấm start lại.
            log.LogError(ex, "Cannot publish jobs of campaign {CampaignId}", id);
            await db.Campaigns.Where(c => c.Id == id)
                .ExecuteUpdateAsync(s => s.SetProperty(c => c.StartedAt, (DateTimeOffset?)null), CancellationToken.None);
            return Results.Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                detail: "Không gửi được job vào RabbitMQ, vui lòng thử lại sau.");
        }

        log.LogInformation("Started campaign {CampaignId}: {Count} jobs queued", id, jobs.Count);
        var dto = (await QueryCampaigns(db, id))[0];
        await hub.Clients.All.SendAsync(HubEvents.CampaignStarted, dto, ct);
        return Results.Accepted($"/campaigns/{id}", dto);
    }

    static async Task<IResult> GetCampaign(Guid id, NotificationDbContext db)
    {
        var found = await QueryCampaigns(db, id);
        return found.Count == 0 ? Results.NotFound() : Results.Ok(found[0]);
    }

    static async Task<IResult> GetDeliveries(Guid id, DeliveryStatus? status, int? page, int? pageSize, NotificationDbContext db)
    {
        if (!await db.Campaigns.AnyAsync(c => c.Id == id)) return Results.NotFound();

        var p = Math.Max(page ?? 1, 1);
        var size = Math.Clamp(pageSize ?? 50, 1, 500);
        var q = db.Deliveries.AsNoTracking().Where(d => d.CampaignId == id);
        if (status is not null) q = q.Where(d => d.Status == status);

        var total = await q.CountAsync();
        var items = await q
            .OrderBy(d => d.Recipient)
            .Skip((p - 1) * size).Take(size)
            .Select(d => new DeliveryDto(d.Id, d.Recipient, d.RecipientName, d.Status, d.Attempts,
                d.LastError, d.ProcessedBy, d.SentAt, d.UpdatedAt))
            .ToListAsync();
        return Results.Ok(new PagedResult<DeliveryDto>(items, p, size, total));
    }

    static async Task<IResult> CreateCampaign(CreateCampaignRequest req, NotificationDbContext db,
        IHubContext<CampaignHub> hub, ILogger<Program> log)
    {
        var errors = new Dictionary<string, string[]>();
        if (string.IsNullOrWhiteSpace(req.Name) || req.Name.Length > 200) errors["name"] = ["Tên chiến dịch bắt buộc, tối đa 200 ký tự."];
        if (string.IsNullOrWhiteSpace(req.Title) || req.Title.Length > 200) errors["title"] = ["Tiêu đề bắt buộc, tối đa 200 ký tự."];
        if (string.IsNullOrWhiteSpace(req.Content) || req.Content.Length > 2000) errors["content"] = ["Nội dung bắt buộc, tối đa 2000 ký tự."];
        if (!Enum.IsDefined(req.Channel)) errors["channel"] = ["Kênh gửi phải là Email hoặc Sms."];

        var groups = req.Groups ?? [];
        var knownGroups = await db.Contacts.Select(c => c.Group).Distinct().ToListAsync();
        var unknown = groups.Except(knownGroups).ToList();
        if (unknown.Count > 0) errors["groups"] = [$"Không có nhóm danh bạ: {string.Join(", ", unknown)}."];
        if (errors.Count > 0) return Results.ValidationProblem(errors);

        var now = DateTimeOffset.UtcNow;
        var campaign = new CampaignEntity
        {
            Id = Guid.CreateVersion7(),
            Name = req.Name.Trim(),
            Title = req.Title.Trim(),
            Content = req.Content.Trim(),
            Channel = req.Channel,
            CreatedAt = now
        };
        // Người nhận = danh sách nhập tay + danh bạ thuộc các nhóm được chọn (lấy email hoặc SĐT theo kênh).
        var contacts = await db.Contacts.Where(c => groups.Contains(c.Group)).ToListAsync();
        var targets = (req.Recipients ?? []).Select(x => (Address: x.Trim(), Name: (string?)null))
            .Concat(contacts.Select(c => (Address: req.Channel == NotificationChannel.Email ? c.Email : c.Phone, Name: (string?)c.Name)))
            .Where(t => t.Address != "")
            .DistinctBy(t => t.Address);
        foreach (var (address, name) in targets)
            campaign.Deliveries.Add(new Delivery { Id = Guid.CreateVersion7(), Recipient = address, RecipientName = name, UpdatedAt = now });

        if (campaign.Deliveries.Count == 0)
            return Results.ValidationProblem(new Dictionary<string, string[]> { ["recipients"] = ["Cần ít nhất một người nhận."] });
        if (campaign.Deliveries.Count > MaxRecipients)
            return Results.ValidationProblem(new Dictionary<string, string[]> { ["recipients"] = [$"Tối đa {MaxRecipients} người nhận mỗi chiến dịch."] });

        db.Campaigns.Add(campaign);
        await db.SaveChangesAsync();
        log.LogInformation("Created campaign {CampaignId} '{Name}' with {Count} recipients",
            campaign.Id, campaign.Name, campaign.Deliveries.Count);

        var dto = (await QueryCampaigns(db, campaign.Id))[0];
        await hub.Clients.All.SendAsync(HubEvents.CampaignCreated, dto);
        return Results.Created($"/campaigns/{campaign.Id}", dto);
    }

    /// <summary>
    /// Gửi thử nội dung chiến dịch tới một địa chỉ qua Notification.Gateway (gRPC) để kiểm tra
    /// trước khi gửi hàng loạt. Không tạo delivery, không ảnh hưởng số liệu chiến dịch.
    /// </summary>
    static async Task<IResult> TestSend(Guid id, TestSendRequest req, NotificationDbContext db,
        NotificationGateway.NotificationGatewayClient gateway, IConfiguration config, ILogger<Program> log,
        CancellationToken ct)
    {
        var recipient = req.Recipient?.Trim() ?? "";
        if (recipient == "")
            return Results.ValidationProblem(new Dictionary<string, string[]> { ["recipient"] = ["Người nhận không được để trống."] });

        var c = await db.Campaigns.AsNoTracking().FirstOrDefaultAsync(x => x.Id == id, ct);
        if (c is null) return Results.NotFound();

        // Deadline: gateway treo thì không giữ request của admin mãi, trả 504 sau TimeoutSeconds.
        // ct: admin đóng kết nối HTTP thì hủy luôn lời gọi gRPC, gateway thấy qua context.CancellationToken.
        var timeout = TimeSpan.FromSeconds(config.GetValue("Gateway:TimeoutSeconds", 5));
        try
        {
            var reply = await gateway.SendAsync(new SendRequest
            {
                Channel = c.Channel == NotificationChannel.Sms ? Channel.Sms : Channel.Email,
                Recipient = recipient,
                Title = c.Title,
                Content = c.Content
            }, headers: new Metadata { { "x-correlation-id", id.ToString() } },
               deadline: DateTime.UtcNow.Add(timeout), cancellationToken: ct);
            log.LogInformation("Test send for campaign {CampaignId} to {Recipient}: {ProviderMessageId}",
                id, recipient, reply.ProviderMessageId);
            return Results.Ok(new TestSendResult(recipient, reply.ProviderMessageId));
        }
        catch (RpcException ex)
        {
            // Đổi status code gRPC sang HTTP để client nhận ProblemDetails dễ hiểu.
            log.LogWarning("Test send for campaign {CampaignId} failed: {Code} {Detail}", id, ex.StatusCode, ex.Status.Detail);
            return ex.StatusCode switch
            {
                StatusCode.InvalidArgument => Results.ValidationProblem(
                    new Dictionary<string, string[]> { ["recipient"] = [ex.Status.Detail] }),
                StatusCode.DeadlineExceeded => Results.Problem(
                    $"Gateway không phản hồi trong {timeout.TotalSeconds:0} giây.", statusCode: StatusCodes.Status504GatewayTimeout),
                // Bên gọi tự hủy (đóng kết nối): không phải lỗi gateway, 499 theo quy ước nginx.
                StatusCode.Cancelled => Results.StatusCode(499),
                _ => Results.Problem(
                    $"Không gửi được qua gateway ({ex.StatusCode}): {ex.Status.Detail}", statusCode: StatusCodes.Status503ServiceUnavailable)
            };
        }
    }

    internal static async Task<List<CampaignDto>> QueryCampaigns(NotificationDbContext db, Guid? id = null)
    {
        var q = db.Campaigns.AsNoTracking();
        if (id is not null) q = q.Where(c => c.Id == id);

        var rows = await q
            .OrderByDescending(c => c.CreatedAt)
            .Select(c => new
            {
                c,
                Pending = c.Deliveries.Count(d => d.Status == DeliveryStatus.Pending),
                Sent = c.Deliveries.Count(d => d.Status == DeliveryStatus.Sent),
                Failed = c.Deliveries.Count(d => d.Status == DeliveryStatus.Failed)
            })
            .ToListAsync();

        return rows.Select(r => new CampaignDto(
            r.c.Id, r.c.Name, r.c.Title, r.c.Content, r.c.Channel,
            StatusOf(r.c.StartedAt, r.Pending, r.Failed),
            r.Pending + r.Sent + r.Failed, r.Pending, r.Sent, r.Failed,
            r.c.CreatedAt, r.c.StartedAt)).ToList();
    }

    // Trạng thái chiến dịch được suy ra từ số liệu delivery, không lưu riêng
    // nên không bị lệch khi nhiều worker cùng cập nhật.
    static CampaignStatus StatusOf(DateTimeOffset? startedAt, int pending, int failed) =>
        startedAt is null ? CampaignStatus.Draft
        : pending > 0 ? CampaignStatus.Running
        : failed > 0 ? CampaignStatus.CompletedWithErrors
        : CampaignStatus.Completed;
}
