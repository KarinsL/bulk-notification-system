using System.Net.Http.Json;
using Notification.Contracts;

Console.OutputEncoding = System.Text.Encoding.UTF8;
Console.InputEncoding = System.Text.Encoding.UTF8;

// Địa chỉ API lấy từ đối số hoặc biến môi trường, không viết cứng trong mã.
var apiUrl = args.FirstOrDefault() ?? Environment.GetEnvironmentVariable("ApiBaseUrl") ?? "http://localhost:5080";
var http = new HttpClient { BaseAddress = new Uri(apiUrl) };
Console.WriteLine($"Admin Client -> {apiUrl}");

while (true)
{
    Console.WriteLine("""

        ===== QUẢN LÝ CHIẾN DỊCH THÔNG BÁO =====
        2. Danh sách chiến dịch
        0. Thoát
        """);
    var choice = Ask("Chọn");
    try
    {
        switch (choice)
        {
            case "2": await ListCampaigns(); break;
            case "0": return;
            default: Console.WriteLine("Lựa chọn không hợp lệ."); break;
        }
    }
    catch (HttpRequestException ex)
    {
        Console.WriteLine($"Không gọi được API ({apiUrl}): {ex.Message}");
    }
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

static string Ask(string label)
{
    Console.Write($"{label}: ");
    return Console.ReadLine()?.Trim() ?? "";
}

static string Cut(string s, int max) => s.Length <= max ? s : s[..(max - 1)] + "…";
