# Thiết kế hệ thống

## Các thành phần

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| Admin Client | .NET Console, HttpClient, SignalR client | Tạo, gửi thử, khởi chạy, theo dõi chiến dịch |
| Campaign API | ASP.NET Core Minimal API, SignalR, gRPC client | Tiếp nhận chiến dịch, sinh job, đẩy sự kiện realtime |
| Notification Gateway | ASP.NET Core gRPC (HTTP/2) | Cổng gửi Email/SMS (giả lập nhà cung cấp) |
| RabbitMQ | AMQP 0-9-1 | Hàng đợi job gửi thông báo |
| Notification Worker | .NET Worker Service, gRPC client | Nhận job, gọi gateway gửi thông báo, ghi kết quả |
| PostgreSQL | EF Core (Npgsql) | Lưu chiến dịch, người nhận, trạng thái gửi |

## Giao tiếp giữa các dịch vụ

| Từ → Đến | Kiểu | Lý do chọn |
|---|---|---|
| Admin Client → Campaign API | REST (JSON) | Thao tác của người dùng, dễ thử bằng file `.http`/curl |
| Campaign API → Admin Client | SignalR (WebSocket) | Đẩy sự kiện realtime, không phải hỏi lại liên tục |
| Campaign API / Worker → Gateway | gRPC (đồng bộ, HTTP/2, Protobuf) | Gọi nội bộ có hợp đồng chặt (`gateway.proto`), nhỏ gọn, có deadline |
| Campaign API → Worker | RabbitMQ (bất đồng bộ) | Gửi hàng loạt không bắt API chờ, nhiều worker chia việc |

Hợp đồng gRPC (`src/Notification.Contracts/Protos/gateway.proto`): `NotificationGateway.Send`.
Lỗi trả về bằng status code gRPC:

- `INVALID_ARGUMENT`: địa chỉ người nhận sai định dạng, gửi lại cũng không thành công.
- `UNAVAILABLE`: nhà cung cấp tạm thời lỗi, bên gọi có thể thử lại.
- `DEADLINE_EXCEEDED`: bên gọi đặt deadline, gateway không trả lời kịp.
- `CANCELLED`: bên gọi tự hủy (admin đóng kết nối khi đang gửi thử).

Quy ước của hợp đồng:

- Chỉ dùng unary RPC (một yêu cầu, một phản hồi) vì mỗi thông báo gửi độc lập. Tiến độ chiến dịch
  đã đẩy qua SignalR nên không cần server streaming.
- `Channel` giá trị 0 là `CHANNEL_UNSPECIFIED`: proto3 gán 0 cho trường chưa đặt, gateway trả
  `INVALID_ARGUMENT` thay vì hiểu nhầm thành Email. Không đổi field number đã dùng; trường bỏ đi
  thì đánh dấu `reserved`.
- Id chiến dịch đi theo metadata `x-correlation-id` (thông tin phụ trợ để đối chiếu log),
  không nằm trong message.
- Bên gọi luôn đặt deadline và truyền `CancellationToken`; gateway truyền `context.CancellationToken`
  xuống tác vụ chậm. Hết hạn hay hủy không hoàn tác việc gateway có thể đã gửi, nên thử lại có thể
  gửi trùng; `reference` (Id delivery) là khóa để nhà cung cấp thật khử trùng.

## Luồng xử lý dự kiến

1. Admin Client gọi `POST /campaigns` → API lưu chiến dịch và một bản ghi `Delivery`
   (trạng thái `Pending`) cho mỗi người nhận.
2. (Tuỳ chọn) `POST /campaigns/{id}/test-send` → API gọi gateway qua gRPC gửi thử nội dung
   tới một địa chỉ, trả kết quả ngay (đồng bộ).
3. `POST /campaigns/{id}/start` → API tạo một job cho mỗi `Delivery` và publish vào
   queue `notification.jobs` (durable, message persistent). API trả `202 Accepted` ngay,
   không chờ gửi xong.
4. Nhiều Worker cùng consume queue (competing consumers). Mỗi worker gọi gateway gửi
   thông báo, cập nhật `Delivery` thành `Sent` hoặc `Failed` rồi mới `ack`.
5. Tiến độ chiến dịch (`Pending/Sent/Failed`) được tính trực tiếp từ bảng `Delivery`.

## Mô hình dữ liệu

- `Campaign`: tên, tiêu đề, nội dung, kênh (Email/Sms), thời điểm tạo/bắt đầu.
- `Delivery`: job gửi cho một người nhận: địa chỉ, trạng thái, số lần thử, lỗi cuối,
  worker đã xử lý, thời điểm gửi.
- `Contact`: danh bạ có sẵn theo nhóm để chọn người nhận.
