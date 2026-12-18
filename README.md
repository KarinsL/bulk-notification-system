# Hệ thống gửi thông báo hàng loạt (Đề tài 11)

Bài tập lớn học phần **Phát triển ứng dụng phân tán** – C# / .NET 10.

Hệ thống cho phép tạo chiến dịch thông báo đến nhiều người nhận. API chỉ tiếp nhận và tạo
chiến dịch; các thông báo cụ thể được chia thành job và xử lý bất đồng bộ bởi các Worker.

```text
Admin Client -> Campaign API -> RabbitMQ -> Notification Workers
                     |                         |
                     +------> Database <-------+
```

## Cấu trúc thư mục

| Thư mục | Vai trò |
|---|---|
| `src/Notification.Contracts` | Kiểu dữ liệu dùng chung (DTO, thông điệp) |
| `src/Notification.Infrastructure` | Truy cập dữ liệu dùng chung |
| `src/Campaign.Api` | ASP.NET Core Minimal API tiếp nhận chiến dịch |
| `src/Notification.Gateway` | Dịch vụ gRPC gửi Email/SMS (giả lập nhà cung cấp) |
| `src/Admin.Client` | Console client cho quản trị viên |
| `docs/` | Tài liệu thiết kế |

## Chạy thử

```bash
docker compose up -d postgres
dotnet run --project src/Notification.Gateway   # gRPC, http://localhost:5090
dotnet run --project src/Campaign.Api
dotnet run --project src/Admin.Client
```

API chạy tại `http://localhost:5080`. Dùng file `src/Campaign.Api/Campaign.Api.http`
(VS Code REST Client hoặc Visual Studio) để gửi thử request.

SignalR hub: `http://localhost:5080/hubs/campaigns`, sự kiện `CampaignCreated`.

Gửi thử: `POST /campaigns/{id}/test-send` - API gọi `Notification.Gateway` qua gRPC
(hợp đồng `src/Notification.Contracts/Protos/gateway.proto`). Thiết kế chi tiết: [docs/architecture.md](docs/architecture.md).
