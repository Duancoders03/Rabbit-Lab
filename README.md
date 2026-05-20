# PHÒNG LAB THỰC HÀNH RABBITMQ THỰC CHIẾN (PRODUCTION-READY)
## Hệ thống xử lý tác vụ nền và chịu lỗi nâng cao với RabbitMQ

Chào mừng bạn đến với dự án thực hành chuyên sâu về **RabbitMQ**. Dự án này được thiết kế dựa trên các bài toán thực tế trong doanh nghiệp, tập trung vào việc xây dựng hệ thống xử lý tác vụ nền bất đồng bộ (Background Jobs), phân phối tải công bằng (Fair Dispatch), định tuyến sự kiện linh hoạt (Topic Exchange) và quản trị lỗi nâng cao với hàng đợi thư rác (Dead Letter Queue - DLQ).

---

## 🧭 1. Cấu trúc Thư mục Dự án

Hệ thống được tổ chức khoa học nhằm phân tách rõ ràng giữa mã nguồn triển khai và tài liệu đặc tả kiến trúc:

```text
RabbitMQ/
├── docs/                                          # Tài liệu đặc tả và thiết kế kiến trúc chuyên sâu
│   ├── level1_work_queue_dlq_spec.md              # Hướng dẫn chi tiết Level 1 (Work Queue & DLQ)
│   ├── level2_topic_work_queue_dlq_spec.md        # Hướng dẫn chi tiết Level 2 (Topic + Work Queue + DLQ)
│   ├── rabbitmq_practice_spec.md                  # Sổ tay thực hành RabbitMQ toàn tập
│   └── topic_work_queue_dlq_architecture.md       # Bản thiết kế kiến trúc Topic + Work Queue + DLQ
├── src/                                           # Mã nguồn ứng dụng
│   ├── level1_work_queue_dlq/                     # Triển khai Lab Level 1 (Work Queue + DLQ)
│   │   ├── publisher.js                           # Web API giả lập gửi yêu cầu xuất báo cáo PDF
│   │   └── worker.js                              # Dịch vụ nền nhận task, render PDF & xử lý lỗi sang DLQ
│   └── level2_topic_work_queue_dlq/                # Triển khai Lab Level 2 (Topic + Work Queue + DLQ)
│       ├── publisher.js                           # Order Service (Phát các sự kiện đơn hàng)
│       ├── inventory_worker.js                    # Dịch vụ Kho (Lắng nghe order.event.paid)
│       └── notification_worker.js                 # Dịch vụ Thông báo (Lắng nghe order.event.*)
├── .gitignore                                     # Danh sách loại trừ cấu hình Git
├── package.json                                   # Cấu hình dự án & thư viện NPM (amqplib)
└── package-lock.json
```

---

## 🛠️ 2. Hướng dẫn Chạy Thử nghiệm Nhanh

### Bước 1: Khởi dựng RabbitMQ Broker bằng Docker
Chạy lệnh dưới đây trong Terminal (CMD/PowerShell) để dựng nhanh một cụm Broker RabbitMQ kèm giao diện quản trị trực quan:
```bash
docker run -d --name rabbitmq-practice -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```
> 📊 **Dashboard Quản trị:** Truy cập tại địa chỉ [http://localhost:15672](http://localhost:15672) (Tài khoản/Mật khẩu mặc định: `guest` / `guest`).

### Bước 2: Cài đặt Thư viện
Di chuyển vào thư mục dự án và tiến hành cài đặt gói thư viện kết nối `amqplib` của Node.js:
```bash
npm install
```

### Bước 3: Khởi chạy Worker (Consumer) nhận tin nhắn
Mở một Terminal mới và chạy Worker để bắt đầu lắng nghe tác vụ:
```bash
node src/level1_work_queue_dlq/worker.js
```
*(Nếu muốn kiểm tra cơ chế phân phối tải công bằng - **Fair Dispatch**, hãy mở thêm 1 Terminal nữa và chạy lệnh trên để chạy song song 2 Workers).*

### Bước 4: Khởi chạy Publisher (Web API) gửi tin nhắn
Mở một Terminal khác và kích hoạt luồng đẩy tác vụ giả lập:
```bash
node src/level1_work_queue_dlq/publisher.js
```

---

## 📚 3. Các Tài liệu Hướng dẫn Chuyên sâu

Để nắm vững lý thuyết và các kịch bản kiểm thử trong dự án này, bạn hãy tham khảo các tài liệu chuyên đề chi tiết sau trong thư mục `docs/`:

*   🚀 **[Đặc tả thực hành Level 1](./docs/level1_work_queue_dlq_spec.md):** Khám phá mô hình phân phối tải bất đồng bộ (Work Queue), cơ chế Prefetch = 1, xác nhận thủ công và cách giả lập lỗi logic nghiệp vụ để đẩy tin nhắn sang DLQ.
*   🔥 **[Đặc tả thực hành Level 2](./docs/level2_topic_work_queue_dlq_spec.md):** Triển khai kiến trúc nâng cao tích hợp **Topic Exchange + Work Queue + DLQ** giả lập hệ thống E-Commerce E-Fulfillment ngoài thực tế.
*   🧭 **[Bản thiết kế kiến trúc nâng cao](./docs/topic_work_queue_dlq_architecture.md):** Phân tích mô hình kiến trúc đỉnh cao kết hợp giữa **Topic Exchange + Work Queue + DLQ** áp dụng trong các hệ thống Microservices hiện nay kèm các Best Practices thực chiến khi đi làm (Graceful Shutdown, Exponential Backoff, Idempotency).
*   📚 **[Sổ tay thực hành RabbitMQ toàn tập](./docs/rabbitmq_practice_spec.md):** Bản đồ chọn lọc công nghệ giúp phân biệt giữa kiến trúc hàn lâm và các giải pháp thực tế trên Production.
