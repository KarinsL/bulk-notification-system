using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using Notification.Contracts;
using Polly;

Console.OutputEncoding = System.Text.Encoding.UTF8;
Console.InputEncoding = System.Text.Encoding.UTF8;

// Địa chỉ API lấy từ đối số hoặc biến môi trường, không viết cứng trong mã.
var apiUrl = args.FirstOrDefault() ?? Environment.GetEnvironmentVariable("ApiBaseUrl") ?? "http://localhost:5080";
var http = CreateHttpClient(apiUrl);
Console.WriteLine($"Admin Client -> {apiUrl}");

// Kết nối SignalR để nhận sự kiện realtime từ Campaign API.
var hub = new HubConnectionBuilder()
    .WithUrl(new Uri(http.BaseAddress!, HubEvents.HubPath))
    .WithAutomaticReconnect()
    .Build();
hub.On<CampaignDto>(HubEvents.CampaignCreated, c =>
    Console.WriteLine($"\n[realtime] Chiến dịch mới: '{c.Name}' ({c.Total} người nhận)"));
hub.On<CampaignDto>(HubEvents.CampaignStarted, c =>
    Console.WriteLine($"\n[realtime] Chiến dịch '{c.Name}' bắt đầu gửi {c.Total} thông báo"));

// Chỉ in tiến độ của chiến dịch đang theo dõi (server cũng chỉ gửi cho nhóm đã JoinCampaign).
Guid? watching = null;
hub.On<DeliveryStatusChanged>(HubEvents.DeliveryUpdated, e =>
{
    if (e.CampaignId != watching) return;
    Console.WriteLine($"  {e.OccurredAt.ToLocalTime():HH:mm:ss} [{Cut(e.WorkerId, 12),-12}] {e.Status,-7} lần {e.Attempts} {e.Recipient} {e.Error}");
});
// Sau khi tự kết nối lại, server đã quên nhóm cũ nên phải join lại.
hub.Reconnected += async _ =>
{
    if (watching is Guid id) await hub.InvokeAsync("JoinCampaign", id);
};
try
{
    await hub.StartAsync();
    Console.WriteLine("Đã kết nối SignalR.");
}
catch (Exception ex)
{
    Console.WriteLine($"Chưa kết nối được SignalR ({ex.Message}), vẫn dùng được REST.");
}

while (true)
{
    Console.WriteLine("""

        ===== QUẢN LÝ CHIẾN DỊCH THÔNG BÁO =====
        1. Tạo chiến dịch
        2. Danh sách chiến dịch
        3. Chi tiết chiến dịch
        4. Tra cứu kết quả gửi
        5. Gửi thử tới một địa chỉ
        6. Bắt đầu gửi chiến dịch
        7. Chạy lại các job thất bại
        8. Theo dõi tiến độ realtime
        0. Thoát
        """);
    var choice = Ask("Chọn");
    try
    {
        switch (choice)
        {
            case "1": await CreateCampaign(); break;
            case "2": await ListCampaigns(); break;
            case "3": await ShowCampaign(); break;
            case "4": await ShowDeliveries(); break;
            case "5": await TestSend(); break;
            case "6": await StartCampaign(); break;
            case "7": await RetryFailed(); break;
            case "8": await Watch(); break;
            case "0": return;
            default: Console.WriteLine("Lựa chọn không hợp lệ."); break;
        }
    }
    catch (HttpRequestException ex)
    {
        Console.WriteLine($"Không gọi được API ({apiUrl}): {ex.Message}");
    }
    catch (ExecutionRejectedException ex)
    {
        // Quá thời gian chờ, hoặc circuit breaker đang ngắt vì API lỗi liên tục.
        Console.WriteLine($"API tạm thời không phản hồi ({apiUrl}): {ex.Message}");
    }
}

// HttpClient có giới hạn thời gian và tự thử lại khi API lỗi tạm thời (mất kết nối, 5xx, quá hạn).
static HttpClient CreateHttpClient(string baseUrl)
{
    var services = new ServiceCollection();
    services.AddHttpClient("api", c =>
        {
            c.BaseAddress = new Uri(baseUrl);
            c.Timeout = Timeout.InfiniteTimeSpan; // thời gian chờ do chính sách bên dưới quyết định
        })
        .AddStandardResilienceHandler(o =>
        {
            // Mỗi lần gọi dài hơn deadline 5 giây của gửi thử để nhận được 504 từ API thay vì tự cắt trước.
            o.AttemptTimeout.Timeout = TimeSpan.FromSeconds(15);
            o.TotalRequestTimeout.Timeout = TimeSpan.FromSeconds(40);
            o.Retry.MaxRetryAttempts = 3;
            o.Retry.Delay = TimeSpan.FromSeconds(1);
            o.Retry.BackoffType = DelayBackoffType.Exponential;
            o.Retry.UseJitter = true;
            // Chỉ thử lại GET: thử lại POST có thể tạo trùng chiến dịch.
            o.Retry.DisableForUnsafeHttpMethods();
            o.Retry.OnRetry = a =>
            {
                Console.WriteLine($"API chưa phản hồi, thử lại lần {a.AttemptNumber + 1}/3...");
                return ValueTask.CompletedTask;
            };
        });
    return services.BuildServiceProvider().GetRequiredService<IHttpClientFactory>().CreateClient("api");
}

async Task CreateCampaign()
{
    var name = Ask("Tên chiến dịch");
    var title = Ask("Tiêu đề");
    var content = Ask("Nội dung");
    var channel = Ask("Kênh (1=Email, 2=Sms)") == "2" ? NotificationChannel.Sms : NotificationChannel.Email;

    // Người nhận: chọn theo nhóm danh bạ và/hoặc nhập tay.
    var contacts = await http.GetFromJsonAsync<List<ContactDto>>("/contacts") ?? [];
    Console.WriteLine("Nhóm danh bạ có sẵn:");
    foreach (var g in contacts.GroupBy(c => c.Group))
        Console.WriteLine($"  - {g.Key}: {g.Count()} liên hệ");
    var groups = Split(Ask("Chọn nhóm (cách nhau bởi dấu phẩy, Enter để bỏ qua)"));
    var kind = channel == NotificationChannel.Email ? "email" : "số điện thoại";
    var recipients = Split(Ask($"Nhập thêm {kind} người nhận (cách nhau bởi dấu phẩy, Enter để bỏ qua)"));

    // Danh sách lớn: đọc từ file, mỗi dòng một người nhận (lấy cột đầu nếu là CSV).
    var file = Ask("File danh sách người nhận (Enter để bỏ qua)").Trim('"');
    if (file != "")
    {
        if (File.Exists(file))
        {
            var fromFile = File.ReadLines(file)
                .Select(line => line.Split(',', ';')[0].Trim())
                .Where(x => x != "" && !x.StartsWith('#'))
                .ToList();
            recipients.AddRange(fromFile);
            Console.WriteLine($"Đọc {fromFile.Count} người nhận từ file.");
        }
        else Console.WriteLine("Không tìm thấy file, bỏ qua.");
    }

    var res = await http.PostAsJsonAsync("/campaigns",
        new CreateCampaignRequest(name, title, content, channel, recipients, groups));
    var created = await ReadOrPrintError<CampaignDto>(res);
    if (created is not null)
        Console.WriteLine($"Đã tạo chiến dịch '{created.Name}' với {created.Total} người nhận (Id: {created.Id}).");
}

async Task<List<CampaignDto>> ListCampaigns()
{
    var list = await http.GetFromJsonAsync<List<CampaignDto>>("/campaigns") ?? [];
    Console.WriteLine($"{"#",-3} {"Tên chiến dịch",-30} {"Kênh",-6} {"Trạng thái",-20} {"Tổng",5} {"Chờ",5} {"Đã gửi",6} {"Lỗi",5}");
    for (var i = 0; i < list.Count; i++)
    {
        var c = list[i];
        Console.WriteLine($"{i + 1,-3} {Cut(c.Name, 30),-30} {c.Channel,-6} {c.Status,-20} {c.Total,5} {c.Pending,5} {c.Sent,6} {c.Failed,5}");
    }
    if (list.Count == 0) Console.WriteLine("(chưa có chiến dịch)");
    return list;
}

async Task<CampaignDto?> PickCampaign()
{
    var list = await ListCampaigns();
    if (list.Count == 0) return null;
    if (int.TryParse(Ask("Chọn chiến dịch số"), out var n) && n >= 1 && n <= list.Count) return list[n - 1];
    Console.WriteLine("Số thứ tự không hợp lệ.");
    return null;
}

async Task ShowCampaign()
{
    var picked = await PickCampaign();
    if (picked is null) return;
    var c = await ReadOrPrintError<CampaignDto>(await http.GetAsync($"/campaigns/{picked.Id}"));
    if (c is null) return;
    Console.WriteLine($"""
        Id         : {c.Id}
        Tên        : {c.Name}
        Tiêu đề    : {c.Title}
        Nội dung   : {c.Content}
        Kênh       : {c.Channel}
        Trạng thái : {c.Status}
        Tạo lúc    : {c.CreatedAt.ToLocalTime():dd/MM/yyyy HH:mm:ss}
        Bắt đầu    : {c.StartedAt?.ToLocalTime().ToString("dd/MM/yyyy HH:mm:ss") ?? "-"}
        Tổng {c.Total} | Pending {c.Pending} | Sent {c.Sent} | Failed {c.Failed}
        """);
}

async Task ShowDeliveries()
{
    var c = await PickCampaign();
    if (c is null) return;
    var filter = Ask("Lọc trạng thái (Enter=tất cả, 1=Pending, 2=Sent, 3=Failed)") switch
    {
        "1" => "&status=Pending",
        "2" => "&status=Sent",
        "3" => "&status=Failed",
        _ => ""
    };

    for (var page = 1; ; page++)
    {
        var res = await ReadOrPrintError<PagedResult<DeliveryDto>>(
            await http.GetAsync($"/campaigns/{c.Id}/deliveries?page={page}&pageSize=20{filter}"));
        if (res is null) return;

        Console.WriteLine($"{"Người nhận",-28} {"Trạng thái",-8} {"Lần",3} {"Worker",-14} Lỗi");
        foreach (var d in res.Items)
            Console.WriteLine($"{Cut(d.Recipient, 28),-28} {d.Status,-8} {d.Attempts,3} {Cut(d.ProcessedBy ?? "-", 14),-14} {d.LastError}");

        var pages = Math.Max(1, (res.TotalCount + res.PageSize - 1) / res.PageSize);
        Console.WriteLine($"-- Trang {res.Page}/{pages}, {res.TotalCount} kết quả --");
        if (page >= pages || Ask("Enter = trang sau, q = dừng").Equals("q", StringComparison.OrdinalIgnoreCase)) return;
    }
}

// Gửi thử nội dung chiến dịch tới một địa chỉ (API chuyển tiếp sang Notification.Gateway qua gRPC).
async Task TestSend()
{
    var c = await PickCampaign();
    if (c is null) return;
    var to = Ask(c.Channel == NotificationChannel.Email ? "Email nhận thử" : "Số điện thoại nhận thử");
    var res = await ReadOrPrintError<TestSendResult>(
        await http.PostAsJsonAsync($"/campaigns/{c.Id}/test-send", new TestSendRequest(to)));
    if (res is not null)
        Console.WriteLine($"Đã gửi thử tới {res.Recipient} (mã nhà cung cấp: {res.ProviderMessageId}).");
}

async Task StartCampaign()
{
    var c = await PickCampaign();
    if (c is null) return;
    var started = await ReadOrPrintError<CampaignDto>(await http.PostAsync($"/campaigns/{c.Id}/start", null));
    if (started is not null)
        Console.WriteLine($"Đã đưa {started.Pending} job vào hàng đợi. Worker đang xử lý bất đồng bộ.");
}

async Task RetryFailed()
{
    var c = await PickCampaign();
    if (c is null) return;
    var res = await ReadOrPrintError<RetryResult>(await http.PostAsync($"/campaigns/{c.Id}/retry-failed", null));
    if (res is not null)
        Console.WriteLine(res.Requeued == 0 ? "Không có job thất bại." : $"Đã đưa lại {res.Requeued} job thất bại vào hàng đợi.");
}

async Task Watch()
{
    if (hub.State != HubConnectionState.Connected)
    {
        Console.WriteLine("Chưa kết nối SignalR, không theo dõi realtime được.");
        return;
    }
    var c = await PickCampaign();
    if (c is null) return;

    watching = c.Id;
    await hub.InvokeAsync("JoinCampaign", c.Id);
    Console.WriteLine($"Đang theo dõi '{c.Name}'. Nhấn Enter để dừng.");
    Console.ReadLine();
    watching = null;
    await hub.InvokeAsync("LeaveCampaign", c.Id);

    var now = await http.GetFromJsonAsync<CampaignDto>($"/campaigns/{c.Id}");
    if (now is not null)
        Console.WriteLine($"Tiến độ: {now.Status} | Tổng {now.Total} | Pending {now.Pending} | Sent {now.Sent} | Failed {now.Failed}");
}

static string Ask(string label)
{
    Console.Write($"{label}: ");
    return Console.ReadLine()?.Trim() ?? "";
}

static List<string> Split(string s) =>
    s.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).ToList();

// In lỗi trả về từ API (ProblemDetails / ValidationProblem) thay vì ném ngoại lệ.
static async Task<T?> ReadOrPrintError<T>(HttpResponseMessage res)
{
    if (res.IsSuccessStatusCode) return await res.Content.ReadFromJsonAsync<T>();

    Console.WriteLine($"Lỗi {(int)res.StatusCode} ({res.StatusCode})");
    var body = await res.Content.ReadAsStringAsync();
    try
    {
        using var doc = JsonDocument.Parse(body);
        if (doc.RootElement.TryGetProperty("errors", out var errors))
            foreach (var field in errors.EnumerateObject())
                foreach (var msg in field.Value.EnumerateArray())
                    Console.WriteLine($"  - {field.Name}: {msg.GetString()}");
        else if (doc.RootElement.TryGetProperty("detail", out var detail))
            Console.WriteLine($"  {detail.GetString()}");
    }
    catch (JsonException)
    {
        if (body != "") Console.WriteLine($"  {body}");
    }
    return default;
}

static string Cut(string s, int max) => s.Length <= max ? s : s[..(max - 1)] + "…";
