# 🚀 PHÒNG LAB THỰC HÀNH RABBITMQ E-COMMERCE (PRODUCTION-READY)
## Hệ thống xử lý đơn hàng & Fulfillment chịu lỗi chuyên sâu với RabbitMQ

Chào mừng bạn đến với dự án thực hành chuyên sâu về **RabbitMQ**. Dự án này được thiết kế và xây dựng thành một **Hệ thống E-Commerce hợp nhất** mô phỏng kiến trúc vi dịch vụ (Microservices) Event-Driven ngoài đời thực. Hệ thống tích hợp toàn bộ các kỹ thuật thiết kế hàng đầu: **Work Queue**, **Topic Exchange**, **Dead Letter Queue (DLQ)** cách ly lỗi, cùng các Best Practices thực chiến như **Idempotency (Tính bất biến)**, **Exponential Backoff Retry**, và **Graceful Shutdown**.

---

## 🧭 1. Cấu Trúc Thư Mục Dự Án

Mã nguồn được thiết kế sạch sẽ, tách biệt vai trò rõ ràng giữa các vi dịch vụ:

```text
RabbitMQ/
├── docs/                                          # Tài liệu đặc tả và thiết kế kiến trúc chuyên sâu
│   ├── rabbitmq_practice_spec.md                  # Sổ tay lý thuyết RabbitMQ thực chiến
│   └── topic_work_queue_dlq_architecture.md       # Bản thiết kế kiến trúc Topic + Work Queue + DLQ cốt lõi
├── src/                                           # Mã nguồn triển khai
│   ├── config/
│   │   └── rabbitmq.js                            # Kết nối bền bỉ (Resilient) & Tự động khởi tạo sơ đồ hàng đợi E-Commerce
│   ├── utils/
│   │   ├── logger.js                              # Ghi logs console màu sắc chuyên nghiệp
│   │   └── audit_dlq.js                           # CLI Tool dọn dẹp và đối soát lỗi DLQ
│   ├── publisher/
│   │   └── public/
│   │       └── index.html                         # Giao diện Cửa hàng trực tuyến (Glassmorphism Dark UI)
│   ├── publisher.js                               # API Order Service + Cổng truyền phát logs SSE thời gian thực
│   └── workers/
│       ├── inventory_worker.js                    # Dịch vụ Kho (Lắng nghe order.paid để đóng gói)
│       └── notification_worker.js                 # Dịch vụ Email (Lắng nghe order.* để gửi thông báo)
├── .gitignore                                     # Danh sách loại trừ cấu hình Git
├── run_all.bat                                    # Kịch bản tự động hóa bật Docker & chạy cả dự án với 1 click trên Windows
├── package.json                                   # Cấu hình dự án & thư viện NPM (amqplib, express, dotenv)
└── package-lock.json
```

---

## 🛠️ 2. Hướng Dẫn Khởi Chạy Nhanh trên Windows

Để đơn giản hóa tối đa quy trình khởi chạy nhiều terminal cùng lúc, dự án cung cấp 2 giải pháp:

### Cách 1: Khởi chạy Tự động (Khuyên dùng)
Bạn chỉ cần click đúp chuột vào file **`run_all.bat`** tại thư mục gốc dự án (hoặc chạy lệnh dưới đây trong CMD/PowerShell):
```powershell
.\run_all.bat
```
*Kịch bản sẽ tự động bật Docker Container `rabbitmq-practice`, kết nối và mở độc lập 3 cửa sổ terminal riêng biệt cho **Store API**, **Inventory Worker**, và **Notification Worker**.*

### Cách 2: Khởi chạy Thủ công bằng dòng lệnh

1. **Bật RabbitMQ Broker qua Docker:**
   ```bash
   docker run -d --name rabbitmq-practice -p 5672:5672 -p 15672:15672 rabbitmq:3-management
   ```
   *(Trang quản trị UI: [http://localhost:15672](http://localhost:15672) - Tài khoản: `guest` / Mật khẩu: `guest`)*

2. **Cài đặt thư viện:**
   ```bash
   npm install
   ```

3. **Khởi chạy API Store (Terminal 1):**
   ```bash
   npm run start:store
   ```

4. **Khởi chạy Dịch vụ Kho (Terminal 2):**
   ```bash
   npm run start:inventory
   ```

5. **Khởi chạy Dịch vụ Email (Terminal 3):**
   ```bash
   npm run start:notification
   ```

---

## 📊 3. Các Kịch Bản Thử Nghiệm Thực Tế (Qua Dashboard Store)

Hãy mở trình duyệt của bạn và truy cập địa chỉ: **[http://localhost:3000](http://localhost:3000)**

### Kịch bản 1: Luồng xử lý bình thường (`order.paid`)
*   **Thao tác:** Nhấn nút **Đặt Hàng & Thanh Toán** trên giao diện.
*   **Kết quả:** Sàn giao dịch `ecommerce.order_events` nhận tin với routing key `order.paid`. Hàng đợi Kho (`inventory_tasks`) và hàng đợi Email (`notification_tasks`) đều nhận được tin nhắn và xử lý song song trong thời gian thực.

### Kịch bản 2: Cơ chế lọc thông điệp qua Topic Exchange (`order.created`)
*   **Thao tác:** Đổi trạng thái đơn hàng thành **Chỉ Tạo Đơn Mới (order.created)** rồi bấm Đặt Hàng.
*   **Kết quả:** Chỉ có dịch vụ Email tiếp nhận để gửi lời chúc đơn mới thành công, dịch vụ Kho hoàn toàn phớt lờ tin nhắn này do khóa liên kết (Binding Key) của nó chỉ khớp chính xác từ khóa `order.paid`.

### Kịch bản 3: Sập hệ thống & Cách ly tin nhắn lỗi sang DLQ
*   **Thao tác:** Chọn trạng thái `order.paid`, tích chọn vào hộp **⚠️ Giả Lập Lỗi Hệ Thống Kho** hoặc **⚠️ Giả Lập Sai Email** và bấm đặt hàng.
*   **Kết quả:** 
    1. Khi nhận gói tin thiếu điều kiện, Worker phát hiện lỗi và ném ra Exception.
    2. **Exponential Backoff Retry:** Worker không vội bỏ cuộc, nó thử lại lần 1 (sau 2s), lần 2 (sau 4s), lần 3 (sau 6s) với hi vọng hệ thống tự phục hồi.
    3. Sau 3 lần nỗ lực thất bại, Worker gọi `nack(requeue=false)` để giải phóng hàng đợi chính và cách ly đơn hàng lỗi sang hàng đợi lỗi tương ứng là **`ecommerce.inventory_failed_dlq`** hoặc **`ecommerce.notification_failed_dlq`**.

---

## ☠️ 4. Công Cụ Đối Soát Lỗi DLQ CLI

Khi có đơn hàng bị cô lập vào DLQ, bạn có thể thực hiện kiểm tra và dọn dẹp hàng đợi lỗi này bằng công cụ CLI:

*   **Đối soát lỗi Hàng tồn kho:**
    ```bash
    npm run audit:inventory-dlq
    ```
*   **Đối soát lỗi Email/SMS:**
    ```bash
    npm run audit:notification-dlq
    ```
*Tool sẽ tự động hiển thị lý do lỗi gốc (`x-death`), thời gian xảy ra lỗi, hàng đợi phát sinh lỗi ban đầu cùng toàn bộ dữ liệu đơn hàng bị lỗi trực quan trên Terminal trước khi thực hiện xóa (ack) giải phóng hàng đợi lỗi.*

---

## 💎 5. Các Kỹ Thuật Thiết Kế Hệ Thống Nổi Bật Tích Hợp Sẵn

*   **Idempotency (Tính bất biến):** Các Consumer lưu vết ID đơn hàng đã xử lý bằng cấu trúc dữ liệu Set (hoặc Database). Nếu RabbitMQ gửi lặp tin nhắn (do sự cố mạng trước khi kịp nhận ACK), Consumer sẽ nhận dạng được và bỏ qua để tránh việc đóng gói hay gửi mail hai lần cho cùng một sự kiện đơn hàng.
*   **Graceful Shutdown (Tắt ứng dụng an toàn):** Khi nhận tín hiệu tắt ứng dụng (`Ctrl+C`), các tiến trình sẽ hủy đăng ký nhận thông điệp mới (`channel.cancel()`), hoàn thành nốt tác vụ đang thực thi dở dang, gửi tín hiệu `ack` xong mới ngắt kết nối và tắt hẳn.
*   **Resilient Reconnect (Tự động khôi phục):** Tự động bắt lỗi ngắt kết nối vật lý và thiết lập luồng thử lại sau mỗi 5 giây nếu RabbitMQ broker gặp sự cố phần cứng hoặc mạng chập chờn.
