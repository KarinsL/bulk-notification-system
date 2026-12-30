# Hệ thống gửi thông báo hàng loạt

Bài tập lớn học phần **Phát triển ứng dụng phân tán** - Đề tài 11 - C# / .NET 10

Sinh viên: **Nguyễn Phạm Phương Lan** - MSSV: DTC245200624 - Lớp: CNTT K23L

Quản trị viên tạo một chiến dịch thông báo (Email hoặc SMS) cho nhiều người nhận. **Campaign API** chỉ
tiếp nhận chiến dịch, chia thành job cho từng người nhận và đưa vào **RabbitMQ**. Nhiều **Notification
Worker** chạy độc lập cùng nhận job, gửi từng thông báo qua **Notification Gateway** bằng **gRPC** và ghi
kết quả vào **PostgreSQL**. Tiến độ gửi được đẩy về **Admin Client** theo thời gian thực qua **SignalR**.

## Chức năng

1. Tạo chiến dịch thông báo (tên, tiêu đề, nội dung, kênh Email/SMS).
2. Chọn người nhận theo nhóm danh bạ, nhập tay hoặc đọc từ file.
3. Gửi thử nội dung tới một địa chỉ qua gateway (gRPC, đồng bộ) trước khi gửi hàng loạt.
4. Bắt đầu chiến dịch: sinh một job cho mỗi người nhận và publish vào RabbitMQ.
5. Nhiều Worker nhận và xử lý job độc lập (competing consumers, prefetch), gửi qua gateway.
6. Ghi nhận kết quả `Sent`/`Failed` của từng thông báo, số lần thử, lỗi, worker xử lý.
7. Theo dõi số lượng `Pending`, `Sent`, `Failed` và trạng thái chiến dịch (REST + realtime SignalR).
8. Tra cứu chi tiết kết quả gửi (lọc theo trạng thái, phân trang).
9. Chạy lại job thất bại: tự động retry lỗi tạm thời qua retry queue; chạy lại thủ công các job `Failed`.

## Kiến trúc

```text
Admin Client ──REST/SignalR──> Campaign API ──job──> RabbitMQ ──job──> Notification Workers (xN)
                                │   │   ^                                     │      │
                                │   │   └──── sự kiện (fanout exchange) ──────┤      │ gRPC
                                │   └──────────────> PostgreSQL <─────────────┘      v
                                └──────── gRPC (gửi thử) ──────────────────> Notification Gateway
```

| Thành phần | Công nghệ | Cổng (máy host) |
|---|---|---|
| `src/Campaign.Api` | ASP.NET Core Minimal API, SignalR, gRPC client, EF Core (Npgsql), RabbitMQ.Client 7 | 5080 (REST, SignalR) |
| `src/Notification.Gateway` | ASP.NET Core gRPC server (HTTP/2 không TLS), giả lập nhà cung cấp Email/SMS | 5090 (gRPC) |
| `src/Notification.Worker` | .NET Worker Service (BackgroundService), RabbitMQ.Client 7, gRPC client, EF Core | - (mặc định 2 bản) |
| `src/Admin.Client` | Console App, HttpClient, SignalR client | - |
| `src/Notification.Contracts` | DTO, thông điệp job/sự kiện, tên queue, hợp đồng gRPC `Protos/gateway.proto` | - |
| `src/Notification.Infrastructure` | DbContext, kết nối và khai báo topology RabbitMQ dùng chung | - |
| `postgres` | PostgreSQL 17, DB `notification_db` | 5432 |
| `rabbitmq` | RabbitMQ 4 (management) | 5672 (AMQP), 15672 (Management UI) |

Cách các thành phần giao tiếp:

| Từ → Đến | Kiểu | Lý do |
|---|---|---|
| Admin Client → Campaign API | REST (JSON) | Thao tác của người dùng, dễ thử bằng file `.http`/PowerShell |
| Campaign API → Admin Client | SignalR (WebSocket) | Đẩy tiến độ realtime, client không phải hỏi lại liên tục |
| Campaign API → Worker | RabbitMQ queue (point-to-point) | API không chờ gửi xong; nhiều worker chia nhau job |
| Worker → Campaign API | RabbitMQ fanout exchange (pub/sub) | Worker phát sự kiện, không cần biết ai lắng nghe |
| API, Worker → Gateway | gRPC (unary, Protobuf) | Gọi nội bộ có hợp đồng chặt, có deadline và mã lỗi rõ ràng |

Thiết kế chi tiết: [docs/architecture.md](docs/architecture.md).

### API

REST (Campaign API):

| Method | Đường dẫn | Mô tả |
|---|---|---|
| `POST` | `/campaigns` | Tạo chiến dịch và danh sách người nhận |
| `GET` | `/campaigns` | Danh sách chiến dịch kèm số `Pending`/`Sent`/`Failed` |
| `GET` | `/campaigns/{id}` | Chi tiết một chiến dịch |
| `POST` | `/campaigns/{id}/test-send` | Gửi thử nội dung tới một địa chỉ qua gateway (gRPC, đồng bộ), không tạo delivery |
| `POST` | `/campaigns/{id}/start` | Sinh một job cho mỗi người nhận, publish vào RabbitMQ rồi trả về ngay |
| `GET` | `/campaigns/{id}/deliveries?status=&page=&pageSize=` | Kết quả gửi từng người nhận, lọc theo trạng thái, phân trang (mặc định 50, tối đa 500) |
| `POST` | `/campaigns/{id}/retry-failed` | Đưa các delivery `Failed` về `Pending` và publish lại |
| `GET` | `/contacts?group=` | Danh bạ mẫu theo nhóm (`SinhVien`, `GiangVien`, `LoiTest`) |
| `GET` | `/health` | Tình trạng PostgreSQL và RabbitMQ |

SignalR hub `/hubs/campaigns`: sự kiện `CampaignCreated`, `CampaignStarted`, `CampaignCompleted` gửi cho mọi client;
`DeliveryUpdated` chỉ gửi cho client đã gọi `JoinCampaign(id)` (nhóm theo chiến dịch).

gRPC (`notification.gateway.v1.NotificationGateway`): `Send(SendRequest) returns (SendReply)`, xem mục [gRPC Gateway](#grpc-gateway).

Ví dụ request: [`src/Campaign.Api/Campaign.Api.http`](src/Campaign.Api/Campaign.Api.http). Tạo chiến dịch bằng PowerShell:

```powershell
$body = @{
  name = "Lịch thi học kỳ 1"; title = "Thông báo lịch thi"
  content = "Lịch thi học kỳ 1 đã có trên cổng đào tạo."; channel = "Email"
  recipients = @("admin@example.com"); groups = @("SinhVien", "LoiTest")
} | ConvertTo-Json
Invoke-RestMethod http://localhost:5080/campaigns -Method Post -ContentType "application/json; charset=utf-8" -Body $body
```

Phản hồi `201 Created`, header `Location: /campaigns/{id}` (1 địa chỉ nhập tay + 8 sinh viên + 2 tài khoản lỗi = 11 người nhận):

```json
{
  "id": "01a28281-77a4-7386-936d-9c9cde1f3743", "name": "Lịch thi học kỳ 1", "title": "Thông báo lịch thi",
  "content": "Lịch thi học kỳ 1 đã có trên cổng đào tạo.", "channel": "Email", "status": "Draft",
  "total": 11, "pending": 11, "sent": 0, "failed": 0,
  "createdAt": "2026-12-17T05:37:32.580565+00:00", "startedAt": null
}
```

Mã trả về chính (lỗi trả về dạng ProblemDetails / ValidationProblem):

| Endpoint | HTTP | Ý nghĩa |
|---|---|---|
| `POST /campaigns` | `201` | Đã tạo, chiến dịch ở trạng thái `Draft` |
| | `400` | Dữ liệu sai: tên/tiêu đề rỗng hoặc quá 200 ký tự, nội dung quá 2000 ký tự, kênh khác `Email`/`Sms`, nhóm không tồn tại, không có người nhận, quá 10.000 người nhận |
| `POST /campaigns/{id}/test-send` | `200` | Gateway đã nhận, trả `providerMessageId` |
| | `400` | Người nhận rỗng, hoặc gateway báo địa chỉ sai (`INVALID_ARGUMENT`) |
| | `503` / `504` | Gateway lỗi hoặc không gọi được / quá deadline (5 giây) |
| `POST /campaigns/{id}/start` | `202` | Broker đã xác nhận mọi job; chiến dịch `Running`, worker xử lý dần |
| | `409` | Chiến dịch đã được bắt đầu trước đó |
| | `503` | RabbitMQ không sẵn sàng, chiến dịch quay về `Draft` để start lại |
| `POST /campaigns/{id}/retry-failed` | `202` / `200` | Đã đưa lại `requeued` job / không có job `Failed` (`requeued = 0`) |
| | `409` | Chiến dịch chưa bắt đầu |
| Mọi endpoint `/{id}` | `404` | Không có chiến dịch |

Trạng thái chiến dịch không lưu riêng mà suy ra từ các delivery, nên không bị lệch khi nhiều worker cùng cập nhật:

| Trạng thái | Điều kiện |
|---|---|
| `Draft` | Chưa start |
| `Running` | Đã start, còn delivery `Pending` |
| `Completed` | Hết `Pending`, không có `Failed` |
| `CompletedWithErrors` | Hết `Pending`, có `Failed` |

## Chạy hệ thống

Yêu cầu: Docker Desktop. Để chạy không dùng Docker cần thêm .NET SDK 10.

### Bằng Docker Compose

```powershell
docker compose up -d --build          # postgres, rabbitmq, gateway, campaign-api, 2 notification-worker
docker compose ps                     # postgres, rabbitmq (healthy), các service còn lại Up
Invoke-RestMethod http://localhost:5080/health
docker compose run --rm admin-client  # mở Admin Client (Console) trong container
```

`/health` trả `{"status":"Healthy","database":true,"rabbitmq":true}`.

| Địa chỉ | Dùng để |
|---|---|
| http://localhost:5080 | Campaign API, SignalR hub `/hubs/campaigns` |
| `localhost:5090` | Notification Gateway (gRPC, HTTP/2 không TLS) |
| http://localhost:15672 | RabbitMQ Management UI (notification/notification-local, chỉ dùng local) |
| `localhost:5432` | PostgreSQL, DB `notification_db` (postgres/postgres) |

Các cổng chỉ mở cho máy local (`127.0.0.1`); container gọi nhau qua mạng nội bộ bằng tên service, không dùng `localhost`.

Thứ tự khởi động: `postgres`, `rabbitmq` và `notification-gateway` `healthy` → `campaign-api` (chờ PostgreSQL rồi tạo
schema, seed danh bạ) `healthy` → `notification-worker`, `admin-client`. Các service ứng dụng có `restart: unless-stopped`.

- Tăng số worker: `docker compose up -d --scale notification-worker=3`.
- Xem log: `docker compose logs -f notification-worker`.
- Dừng: `docker compose down`; thêm `-v` để xóa dữ liệu và seed lại từ đầu.
- Tài khoản, tỉ lệ lỗi giả lập và dạng log ghi đè được bằng biến môi trường hoặc file `.env` (mẫu: [`.env.example`](.env.example)): `POSTGRES_USER`, `POSTGRES_PASSWORD`,
  `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `GATEWAY_FAILURE_RATE` (mặc định `0.2`), `LOG_FORMAT` (`simple` hoặc `json`). Ví dụ chạy không có lỗi giả lập:
  `$env:GATEWAY_FAILURE_RATE=0; docker compose up -d --build`.

### Chạy trực tiếp bằng .NET SDK (để debug)

```powershell
docker compose up -d postgres rabbitmq
dotnet build BulkNotification.slnx
dotnet run --project src/Notification.Gateway  # terminal 1: gRPC http://localhost:5090
dotnet run --project src/Campaign.Api          # terminal 2: http://localhost:5080
dotnet run --project src/Notification.Worker   # terminal 3 (mở thêm terminal để có nhiều worker)
dotnet run --project src/Admin.Client          # terminal 4
```

Admin Client nhận địa chỉ API qua đối số đầu tiên hoặc biến môi trường `ApiBaseUrl` (mặc định `http://localhost:5080`):
`dotnet run --project src/Admin.Client -- http://localhost:5080`.

### Admin Client

Menu:

```text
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
```

- `1`: nhập tên, tiêu đề, nội dung, kênh (`1` Email, `2` Sms); chọn nhóm danh bạ, nhập thêm địa chỉ (cách nhau bởi dấu phẩy)
  và/hoặc đường dẫn file danh sách (mỗi dòng một người nhận; file CSV lấy cột đầu; bỏ qua dòng trống và dòng bắt đầu bằng `#`).
  File mẫu: [`samples/recipients-200.txt`](samples/recipients-200.txt) (200 người nhận, 5 địa chỉ sai định dạng).
- `2`-`7`: chọn chiến dịch theo số thứ tự trong danh sách.
- `8`: tham gia nhóm SignalR của chiến dịch và in từng kết quả gửi ngay khi worker xử lý xong; Enter để dừng.
- Ngoài menu, client in các sự kiện chung: chiến dịch mới, chiến dịch bắt đầu, chiến dịch hoàn tất.

Danh sách, chi tiết và tra cứu kết quả gửi:

```text
#   Tên chiến dịch                 Kênh   Trạng thái            Tổng   Chờ Đã gửi   Lỗi
1   Lịch thi học kỳ 1              Email  CompletedWithErrors     11     0      9     2

Id         : 01a28281-77a4-7386-936d-9c9cde1f3743
Tên        : Lịch thi học kỳ 1
Tiêu đề    : Thông báo lịch thi
Nội dung   : Lịch thi học kỳ 1 đã có trên cổng đào tạo.
Kênh       : Email
Trạng thái : CompletedWithErrors
Tạo lúc    : 17/12/2026 12:37:32
Bắt đầu    : 17/12/2026 12:37:33
Tổng 11 | Pending 0 | Sent 9 | Failed 2

Người nhận                   Trạng thái Lần Worker         Lỗi
khong-hop-le                 Failed     1 1bae4ae8cf3a   Địa chỉ email không hợp lệ
sai@                         Failed     1 1bae4ae8cf3a   Địa chỉ email không hợp lệ
-- Trang 1/1, 2 kết quả --
```

Theo dõi realtime (mục `8`), hai worker (`1bae4ae8cf3a`, `c941559b0cbd`) xử lý xen kẽ, job lỗi tạm thời giữ `Pending` rồi được
thử lại ở lần 2:

```text
Đang theo dõi 'Họp lớp cuối kỳ'. Nhấn Enter để dừng.

[realtime] Chiến dịch 'Họp lớp cuối kỳ' bắt đầu gửi 10 thông báo
  12:38:13 [1bae4ae8cf3a] Sent    lần 1 giang.vt@example.com
  12:38:13 [c941559b0cbd] Pending lần 1 hung.dv@example.com Gateway lỗi tạm thời (Unavailable): Nhà cung cấp tạm thời không phản hồi (giả lập), sẽ thử lại
  12:38:14 [1bae4ae8cf3a] Sent    lần 1 minh.nv@example.com
  ...
  12:38:19 [c941559b0cbd] Sent    lần 2 hung.dv@example.com
  12:38:21 [1bae4ae8cf3a] Sent    lần 2 cuong.lv@example.com
Tiến độ: Running | Tổng 10 | Pending 1 | Sent 9 | Failed 0

[realtime] Chiến dịch 'Họp lớp cuối kỳ' đã xong: Completed, Sent 10/10, Failed 0
```

Lỗi từ API được in theo từng trường thay vì JSON thô, ví dụ `Lỗi 400 (BadRequest)` rồi `- recipient: Địa chỉ email không hợp lệ`;
`409`/`503` in nội dung `detail`. Không gọi được API thì in `Không gọi được API (<địa chỉ>): <lý do>` và quay lại menu.
Mỗi lần gọi API chờ tối đa 15 giây; lệnh đọc (GET) gặp lỗi tạm thời được tự thử lại 3 lần (backoff 1, 2, 4 giây kèm jitter),
lệnh POST không tự thử lại để tránh tạo trùng chiến dịch. SignalR chưa kết nối được thì client vẫn dùng được REST, chỉ mục `8` báo không theo dõi được.

### Kịch bản demo

1. `docker compose up -d --build`, rồi `docker compose run --rm admin-client`.
2. Chọn `1` tạo chiến dịch kênh Email, nhập file `samples/recipients-200.txt`.
3. Chọn `5` gửi thử tới một email để xem trước; thử cả `sai@` để thấy lỗi `INVALID_ARGUMENT` từ gateway.
4. Chọn `6` bắt đầu, rồi `8` theo dõi: các worker khác nhau xử lý job, job lỗi tạm thời được thử lại, cuối cùng nhận
   thông báo chiến dịch hoàn tất.
5. Chọn `3`/`4` xem số liệu và kết quả (lọc `Failed`), `7` chạy lại các job `Failed`.
6. Sự cố: `docker compose stop rabbitmq` rồi `start`: worker tự kết nối lại và xử lý tiếp.
   `docker compose stop notification-gateway`: job gặp lỗi tạm thời, giữ `Pending` và được thử lại qua retry queue (5 giây
   một lần, tối đa 3 lần); bật lại gateway kịp thì gửi được, hết lượt thì `Failed` và chạy lại bằng mục `7`.
   `docker compose stop notification-worker`: worker gửi xong job đang làm rồi mới dừng; API vẫn nhận start (`202`), job nằm
   chờ trong queue đến khi worker chạy lại.

## Kiểm thử

Kiểm thử nhanh toàn bộ luồng (cần stack Docker Compose đang chạy):

```powershell
pwsh scripts/smoke-test.ps1                              # mặc định -Api http://localhost:5080
```

Script kiểm tra `/health`, tạo chiến dịch 12 người nhận, gửi thử qua gateway (`200`, địa chỉ sai `400`), start (`202`, start
lại `409`), chờ worker xử lý hết, đối chiếu `Sent + Failed = Total`, ít nhất 2 job `Failed` (2 địa chỉ sai của nhóm `LoiTest`)
và kết quả lọc `deliveries?status=Failed`. Kết thúc bằng `Smoke test passed.` (mã thoát khác 0 nếu có bước sai).

[`docs/test-scenarios.md`](docs/test-scenarios.md) ghi 30 kịch bản đã chạy thật, kèm thao tác và kết quả thực tế:

| Nhóm | Kịch bản |
|---|---|
| Chức năng REST | Tạo chiến dịch, gộp người nhận trùng, dữ liệu sai, start, start lần hai, không tìm thấy, client trong container |
| RabbitMQ / worker | Nhiều worker chia job, retry tự động, lỗi vĩnh viễn, chạy lại job lỗi, payload hỏng và JSON thiếu `DeliveryId` vào DLQ, worker tắt nhưng API vẫn nhận, worker bị kill trước khi ack (job được giao lại) |
| Sự cố hạ tầng | Mất RabbitMQ khi đang gửi, start khi RabbitMQ tắt, gateway tắt khi đang gửi |
| gRPC | Gửi thử, địa chỉ sai, gateway tắt (`503`), gateway chậm hơn deadline (`504`), hủy khi đang gửi thử, thiếu `channel`, metadata tương quan |
| Realtime | Theo dõi tiến độ qua SignalR |
| Docker | Healthcheck và thứ tự khởi động, dừng worker có kiểm soát, client thử lại khi API tắt, gọi nhau bằng tên service, log JSON |

Một số lệnh hữu ích khi thử sự cố:

```powershell
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
docker compose stop notification-worker; docker compose start notification-worker
docker kill bulk-notification-system-notification-worker-1    # worker chết đột ngột, job chưa ack được giao lại
docker compose stop notification-gateway; docker compose start notification-gateway
```

## RabbitMQ

Topology khai báo ở [`RabbitMqTopology`](src/Notification.Infrastructure/Messaging/RabbitMqTopology.cs), API và worker cùng
gọi nên không phụ thuộc thứ tự khởi động:

| Tên | Loại | Tham số | Vai trò |
|---|---|---|---|
| `notification.jobs` | Queue durable | dead-letter → `notification.jobs.dead` | Job gửi; worker consume, ack thủ công, prefetch 5 |
| `notification.jobs.retry` | Queue durable | TTL 5 giây, dead-letter → `notification.jobs` | Job lỗi tạm thời chờ thử lại (không có consumer) |
| `notification.jobs.dead` | Queue durable | - | Job hỏng (`nack(requeue=false)`) để kiểm tra sau |
| `notification.events` | Fanout exchange durable | - | Sự kiện `DeliveryStatusChanged`; mỗi instance API bind một queue tạm (exclusive, auto-delete) |

| Thông điệp | Body | Thuộc tính AMQP |
|---|---|---|
| Job | `NotificationJob { deliveryId, campaignId, attempt }` (chỉ mang khóa, nội dung đọc từ DB) | `ContentType=application/json`, `Persistent`, `MessageId={deliveryId}:{attempt}`, `CorrelationId={campaignId}` |
| Sự kiện | `DeliveryStatusChanged { campaignId, deliveryId, recipient, status, attempts, error, workerId, occurredAt }` | `MessageId` = EventId (GUID v7), `Type=delivery.status-changed.v1`, `Timestamp`, `CorrelationId={campaignId}` |

Luồng một job: API publish với publisher confirms (`mandatory: true`, theo lô 100) → worker nhận, bỏ qua nếu delivery không còn
`Pending` → gọi gateway → ghi `Sent`/`Failed` (hoặc giữ `Pending` và publish sang retry queue) → ack → phát sự kiện. API nhận
sự kiện, đẩy `DeliveryUpdated` qua SignalR và phát `CampaignCompleted` khi chiến dịch hết `Pending`. Sự kiện có `Type` lạ bị
bỏ qua.

## gRPC Gateway

Hợp đồng [`src/Notification.Contracts/Protos/gateway.proto`](src/Notification.Contracts/Protos/gateway.proto) dùng chung:
gateway sinh server, API và worker sinh client (Grpc.Tools).

- `SendRequest { channel, recipient, title, content, reference }`, `SendReply { provider_message_id, accepted_at_unix_ms }`.
- `Channel`: `CHANNEL_UNSPECIFIED = 0`, `CHANNEL_EMAIL = 1`, `CHANNEL_SMS = 2`. Giá trị 0 dành cho "chưa gán" để bên gọi quên
  đặt kênh không bị hiểu nhầm thành Email.
- `reference` là Id delivery; Id chiến dịch đi theo metadata `x-correlation-id`.
- Gateway giả lập: độ trễ 300-1000 ms, kiểm tra địa chỉ (email hợp lệ có tên miền; số điện thoại 9-15 chữ số), lỗi tạm thời
  ngẫu nhiên theo `FailureRate`.
- Bên gọi đặt deadline (API 5 giây, worker 10 giây) và truyền `CancellationToken`; gateway dừng giả lập ngay khi bên gọi hủy.

| Status code | Khi nào | Worker xử lý | API (`test-send`) trả |
|---|---|---|---|
| `INVALID_ARGUMENT` | Địa chỉ sai định dạng, thiếu `channel` | `Failed` ngay, không thử lại | `400` |
| `UNAVAILABLE` | Nhà cung cấp/gateway tạm lỗi, gateway tắt | Lỗi tạm thời → retry queue | `503` |
| `DEADLINE_EXCEEDED` | Quá deadline bên gọi đặt | Lỗi tạm thời → retry queue | `504` |
| `CANCELLED` | Bên gọi tự hủy (admin đóng kết nối) | Worker không hủy giữa chừng; nếu gặp thì coi là lỗi tạm thời | `499` |

## Cơ sở dữ liệu

Campaign API và worker dùng chung một CSDL PostgreSQL (EF Core + Npgsql). API tạo schema bằng `EnsureCreated` khi khởi động
(chờ PostgreSQL tối đa 10 lần, mỗi lần 3 giây) và seed danh bạ mẫu.

| Bảng | Nội dung |
|---|---|
| `Campaigns` | `Id` (GUID v7), `Name`, `Title`, `Content`, `Channel` (`Email`/`Sms`), `CreatedAt`, `StartedAt` (null = chưa start) |
| `Deliveries` | Một job gửi: `CampaignId`, `Recipient`, `RecipientName`, `Status` (`Pending`/`Sent`/`Failed`), `Attempts`, `LastError`, `ProcessedBy` (worker), `SentAt`, `UpdatedAt`; chỉ mục (`CampaignId`, `Status`) |
| `Contacts` | Danh bạ mẫu: `SinhVien` (8 người), `GiangVien` (2), `LoiTest` (2 tài khoản có email/SĐT sai để minh họa `Failed`) |

Khi tạo chiến dịch, người nhận = danh sách nhập tay + danh bạ của các nhóm được chọn (lấy email hoặc số điện thoại theo kênh),
địa chỉ trùng được gộp. Muốn xóa sạch dữ liệu: `docker compose down -v` rồi `docker compose up -d --build`.

## Khả năng chịu lỗi

| Cơ chế | Cách làm | Cấu hình |
|---|---|---|
| Publisher confirms | API chờ broker xác nhận mọi job mới trả `202`; broker lỗi → `503`, chiến dịch về `Draft` | - |
| Start một lần | `UPDATE ... WHERE StartedAt IS NULL` nguyên tử; request start thứ hai nhận `409`, không publish trùng | - |
| Tách rời thời gian | API không chờ worker; worker tắt thì job nằm `Ready` trong queue durable, message persistent | - |
| Ack sau khi ghi DB | Worker chết trước khi ack → broker giao lại job (`Redelivered=true`, worker ghi log) | - |
| Dừng có kiểm soát | Nhận tín hiệu dừng, worker ngừng nhận job mới, chờ job đang gửi xong và ack rồi mới thoát (`stop_grace_period` 35 giây) | - |
| Idempotent consumer | Chỉ xử lý delivery còn `Pending`, job đến lại bị bỏ qua | - |
| Fair dispatch | `BasicQos` giới hạn job chưa ack mỗi worker | `Worker__PrefetchCount` (5) |
| Retry có độ trễ | Lỗi tạm thời → retry queue (TTL 5 giây) → queue chính; hết lượt → `Failed`. Lỗi vĩnh viễn → `Failed` ngay | `Worker__MaxAttempts` (3) |
| Dead-letter queue | Payload không đọc được hoặc thiếu `DeliveryId` → `notification.jobs.dead`, không lặp vô hạn | - |
| Lỗi hạ tầng khi xử lý | Lỗi DB khi xử lý job: chờ 5 giây rồi `nack(requeue=true)` | - |
| Chạy lại thủ công | `POST /campaigns/{id}/retry-failed` | - |
| Deadline / hủy gRPC | Mỗi lời gọi gateway có deadline và `CancellationToken` | `Gateway__TimeoutSeconds` (API 5, worker 10) |
| Client gọi API | Giới hạn thời gian, retry GET với backoff + jitter, circuit breaker (`Microsoft.Extensions.Http.Resilience`) | - |
| Mất kết nối RabbitMQ | `AutomaticRecoveryEnabled` + `TopologyRecoveryEnabled`; tiến trình nền thử kết nối lần đầu với backoff 2, 4, 8... tối đa 30 giây | - |
| PostgreSQL | `EnableRetryOnFailure`; API chờ DB sẵn sàng trước khi tạo schema | - |
| Docker Compose | Healthcheck PostgreSQL/RabbitMQ/gateway/API, `depends_on: service_healthy`, `restart: unless-stopped` | - |

Giới hạn còn lại (gửi trùng nếu worker chết giữa lúc publish retry và ack, TTL retry cố định, gateway chỉ giả lập, gRPC không TLS...)
ghi ở mục 8 của [docs/architecture.md](docs/architecture.md).

## Quan sát

Log console một dòng, có giờ và scope:

| Service | Scope | Ví dụ |
|---|---|---|
| Notification Worker | `Campaign:{campaignId} Delivery:{deliveryId} Msg:{messageId}` | `Delivery ... -> an.nv@example.com: Sent` |
| Notification Gateway | `Corr:{campaignId} Ref:{deliveryId}` (campaignId đọc từ metadata `x-correlation-id`) | `[Email] -> sai@: Địa chỉ email không hợp lệ` |
| Campaign API | Id chiến dịch trong nội dung log | `Started campaign {id}: 11 jobs queued` |

Lọc toàn bộ luồng của một chiến dịch qua API, worker và gateway:

```powershell
docker compose logs campaign-api notification-worker notification-gateway | Select-String "<campaign-id>"
```

```text
notification-gateway-1  | 05:37:35 info: Notification.Gateway.GatewayService[0] => ... => Corr:01a28281-77a4-7386-936d-9c9cde1f3743 Ref:01a28281-7825-7037-b02a-55bbc7a20e5a [Email] -> lan.bt@example.com: Thông báo lịch thi
```

- `GET /health`: `Healthy`; `Degraded` khi mất RabbitMQ (API vẫn đọc và tạo chiến dịch được, `200`); `Unhealthy` khi mất
  PostgreSQL (`503`).
- Gateway cũng có `/health` (cổng chỉ nhận HTTP/2): `docker compose exec notification-gateway curl --http2-prior-knowledge http://localhost:8080/health`.
- Log dạng JSON có cấu trúc (mỗi trường như `DeliveryId`, `Recipient` là một thuộc tính): `$env:LOG_FORMAT="json"; docker compose up -d`.
- RabbitMQ Management UI (http://localhost:15672): số message `Ready`/`Unacked` của từng queue, số consumer, publish thử message.
- Log gRPC/HttpClient của framework để mức `Warning` cho gọn.

## Cấu hình

Mọi cấu hình nằm ngoài mã nguồn: `appsettings.json` (giá trị mặc định khi chạy local) và biến môi trường trong
`docker-compose.yml` (dấu `__` thay cho `:`).

| Khóa | Ý nghĩa | Dùng ở |
|---|---|---|
| `ConnectionStrings__NotificationDb` | Chuỗi kết nối PostgreSQL | API, Worker |
| `RabbitMQ__HostName`, `RabbitMQ__Port`, `RabbitMQ__UserName`, `RabbitMQ__Password` | Kết nối RabbitMQ | API, Worker |
| `Gateway__Url` | Địa chỉ gRPC của gateway (trong Docker: `http://notification-gateway:8080`) | API, Worker |
| `Gateway__TimeoutSeconds` | Deadline mỗi lời gọi gRPC (API 5, Worker 10) | API, Worker |
| `Gateway__FailureRate` | Tỉ lệ lỗi tạm thời giả lập, 0..1 (mặc định 0.2) | Gateway |
| `Gateway__MinSendDelayMs`, `Gateway__MaxSendDelayMs` | Độ trễ giả lập của nhà cung cấp (300, 1000) | Gateway |
| `Worker__PrefetchCount` | Số job chưa ack tối đa mỗi worker (5) | Worker |
| `Worker__MaxAttempts` | Số lần thử tối đa với lỗi tạm thời (3) | Worker |
| `Logging__Console__FormatterName` | Dạng log console: `simple` (mặc định) hoặc `json` | API, Worker, Gateway |
| `ApiBaseUrl` | Địa chỉ Campaign API (mặc định `http://localhost:5080`) | Admin Client |

## Cấu trúc thư mục

```text
.
├── BulkNotification.slnx
├── docker-compose.yml
├── .env.example                      # Mẫu biến môi trường cho Docker Compose
├── src/
│   ├── Notification.Contracts/       # DTO, job/sự kiện, tên queue, tên sự kiện SignalR, Protos/gateway.proto
│   ├── Notification.Infrastructure/  # Data/: DbContext, entity, DbSetup; Messaging/: kết nối, topology RabbitMQ
│   ├── Campaign.Api/                 # Minimal API, SignalR hub, JobPublisher, DeliveryEventsSubscriber, .http, Dockerfile
│   ├── Notification.Gateway/         # Dịch vụ gRPC gửi Email/SMS giả lập, Dockerfile
│   ├── Notification.Worker/          # JobConsumer, NotificationSender (gRPC client), Dockerfile
│   └── Admin.Client/                 # Console client (REST + SignalR), Dockerfile
├── samples/recipients-200.txt        # Danh sách 200 người nhận mẫu
├── scripts/smoke-test.ps1            # Kiểm thử end-to-end
└── docs/
    ├── architecture.md               # Thiết kế, luồng xử lý, sự kiện, độ tin cậy, giới hạn
    └── test-scenarios.md             # 30 kịch bản kiểm thử và kết quả thực tế
```

## Tiến độ

Mỗi tuần hoàn thành phần ứng với một chương của học phần, mỗi ngày một commit:

| Thời gian | Chương | Nội dung |
|---|---|---|
| 04/12 - 11/12 | 4 | Solution, mô hình dữ liệu EF Core + PostgreSQL, API chiến dịch, SignalR hub, danh bạ, kiểm tra dữ liệu, Admin Client (REST, SignalR, nhập file) |
| 12/12 - 18/12 | 5 | Notification Gateway gRPC, gửi thử, deadline, hủy, metadata, tài liệu thiết kế |
| 19/12 - 25/12 | 6 | RabbitMQ, publisher confirms, Worker (ack/nack, prefetch, idempotent), chạy lại job lỗi |
| 26/12 - 01/01 | 7 | Publish/subscribe sự kiện, tiến độ realtime, `CampaignCompleted` |
| 02/01 - 08/01 | 8, 9 | Retry queue, tự kết nối lại, Dockerfile, Docker Compose, log, README, kịch bản kiểm thử, smoke test |
