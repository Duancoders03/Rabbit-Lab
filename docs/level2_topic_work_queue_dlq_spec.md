# ĐẶC TẢ LỚP HỌC THỰC HÀNH - LEVEL 2: TOPIC EXCHANGE + WORK QUEUE + DLQ
## Đề tài: Hệ thống Xử lý & Hoàn tất Đơn hàng Thương mại Điện tử (E-Commerce Fulfillment)

Mục tiêu của bài thực hành này là giúp bạn hiểu và triển khai một hệ thống Microservices hoàn chỉnh, sử dụng **Topic Exchange** để phân phối sự kiện đơn hàng động bằng Wildcard, kết hợp mô hình **Work Queue** để chia sẻ tải giữa nhiều Worker và cô lập lỗi nghiệp vụ bằng **Dead Letter Queue (DLQ)** riêng biệt.

---

## 🧭 Kiến trúc Hệ thống

Dưới đây là sơ đồ luồng định tuyến và chịu lỗi của hệ thống e-commerce thực tế được triển khai trong bài thực hành này:

```mermaid
graph TD
    %% Publisher Layer
    Publisher["Order Service / Publisher"] -->|Gửi sự kiện kèm Routing Key| TopicEx(("Topic Exchange: order_events"))

    %% Routing Layer to Work Queue 1 (Inventory)
    TopicEx -->|Routing Key: order.event.paid| Q_Inventory["Work Queue: inventory_tasks"]
    
    %% Routing Layer to Work Queue 2 (Notification)
    TopicEx -->|Wildcard Key: order.event.*| Q_Notify["Work Queue: notification_tasks"]

    %% Work Queue 1 - Parallel Workers
    subgraph "Dịch vụ Kho (Inventory Service)"
        Q_Inventory -->|Prefetch: 1| Worker_Inv["Inventory Worker"]
        Worker_Inv -->|Lỗi logic / ITEM-ERR| DLX_Inv(("DLX: inventory_dlx"))
        DLX_Inv -->|Routing Key: failed| Q_Inv_DLQ["DLQ: inventory_failed_dlq"]
    end

    %% Work Queue 2 - Parallel Workers
    subgraph "Dịch vụ Thông báo (Notification Service)"
        Q_Notify -->|Prefetch: 1| Worker_Not["Notification Worker"]
        Worker_Not -->|Lỗi logic / invalid-email| DLX_Not(("DLX: notification_dlx"))
        DLX_Not -->|Routing Key: failed| Q_Not_DLQ["DLQ: notification_failed_dlq"]
    end
```

---

## 📝 Kịch bản Nghiệp vụ (Use Cases)

Hệ thống giả lập 3 loại sự kiện đơn hàng được gửi từ **Order Service (Publisher)**:
1.  `order.event.created` (Đơn hàng khởi tạo thành công)
2.  `order.event.paid` (Đơn hàng thanh toán thành công)
3.  `order.event.cancelled` (Đơn hàng bị hủy)

### 1. Dịch vụ Kho (Inventory Service)
*   Chỉ quan tâm đến các đơn hàng đã thanh toán để trừ kho vật lý và đóng gói hàng.
*   **Binding Key:** `order.event.paid`.
*   **Cơ chế lỗi:** Khi gặp gói hàng chứa sản phẩm đặc biệt lỗi `ITEM-ERR` (Mã sản phẩm lỗi hệ thống), worker phát hiện lỗi logic, gọi `channel.nack(msg, false, false)` để chuyển sang `inventory_failed_dlq`.

### 2. Dịch vụ Thông báo (Notification Service)
*   Quan tâm đến toàn bộ trạng thái của đơn hàng để gửi thông tin cập nhật cho khách hàng qua Email/SMS.
*   **Binding Key:** `order.event.*` (Nhận tất cả trạng thái đơn hàng).
*   **Cơ chế lỗi:** Khi gặp email sai định dạng `invalid-email`, worker bắt lỗi SMTP ảo, gọi `channel.nack(msg, false, false)` để chuyển sang `notification_failed_dlq`.

---

## 🛠️ Cấu trúc Thư mục Dự án

```text
RabbitMQ/
├── docs/
│   ├── level1_work_queue_dlq_spec.md
│   ├── level2_topic_work_queue_dlq_spec.md  (Tài liệu này)
│   ├── rabbitmq_practice_spec.md
│   └── topic_work_queue_dlq_architecture.md
├── src/
│   └── level2_topic_work_queue_dlq/
│       ├── publisher.js           # Phát các sự kiện đơn hàng (created, paid, cancelled)
│       ├── inventory_worker.js    # Dịch vụ Kho (lắng nghe order.event.paid, có DLQ riêng)
│       └── notification_worker.js # Dịch vụ Thông báo (lắng nghe order.event.*, có DLQ riêng)
```

---

## 💻 Chi tiết Triển khai Code Thực tế

### 1. File Publisher (`src/level2_topic_work_queue_dlq/publisher.js`)
*   Khởi tạo Topic Exchange `order_events` với thuộc tính `durable: true`.
*   Gửi 5 tin nhắn kiểm thử với các routing key khác nhau lên Topic Exchange. Trong đó:
    *   Sự kiện `order.event.created` của đơn `ORD-102` chứa email lỗi `invalid-email`.
    *   Sự kiện `order.event.paid` của đơn `ORD-103` chứa sản phẩm lỗi `ITEM-ERR`.

### 2. File Dịch vụ Kho (`src/level2_topic_work_queue_dlq/inventory_worker.js`)
*   Khai báo DLX `inventory_dlx` (Direct Exchange) và DLQ `inventory_failed_dlq`, liên kết chúng qua routing key `failed`.
*   Khai báo hàng đợi chính `inventory_tasks` liên kết với DLX và bind vào Topic Exchange `order_events` bằng key `order.event.paid`.
*   Có thiết lập prefetch limit = 1, xác nhận thủ công, và cơ chế **Graceful Shutdown** kết thúc an toàn.

### 3. File Dịch vụ Thông báo (`src/level2_topic_work_queue_dlq/notification_worker.js`)
*   Khai báo DLX `notification_dlx` và DLQ `notification_failed_dlq`.
*   Khai báo hàng đợi chính `notification_tasks` liên kết với DLX và bind vào Topic Exchange `order_events` bằng key đại diện `order.event.*`.
*   Có thiết lập prefetch limit = 1, xác nhận thủ công, và cơ chế **Graceful Shutdown** kết thúc an toàn.

---

## 🎯 Kịch bản Chạy thử nghiệm để Kiểm chứng

### Bước 1: Khởi chạy Dịch vụ Kho (Inventory Service)
Mở cửa sổ Terminal thứ 1 và chạy lệnh:
```bash
node src/level2_topic_work_queue_dlq/inventory_worker.js
```
*Bạn sẽ thấy thông báo:* `📦 [Inventory Worker] Đang lắng nghe luồng sự kiện [order.event.paid]...`

### Bước 2: Khởi chạy Dịch vụ Thông báo (Notification Service)
Mở cửa sổ Terminal thứ 2 và chạy lệnh:
```bash
node src/level2_topic_work_queue_dlq/notification_worker.js
```
*Bạn sẽ thấy thông báo:* `✉️ [Notification Worker] Đang lắng nghe luồng sự kiện [order.event.*]...`

### Bước 3: Phát sự kiện từ Order Service (Publisher)
Mở cửa sổ Terminal thứ 3 và chạy lệnh:
```bash
node src/level2_topic_work_queue_dlq/publisher.js
```

---

## 📊 Kết quả Mong đợi Quan sát được

### 1. Trên Terminal của Inventory Worker:
*   Chỉ nhận đúng 2 tin nhắn của sự kiện `order.event.paid` (đơn `ORD-101` và `ORD-103`). Hoàn toàn bỏ qua các sự kiện khác.
*   Xử lý thành công đơn `ORD-101`.
*   Đơn `ORD-103` chứa sản phẩm lỗi `ITEM-ERR` lập tức được kích hoạt `nack` cách ly sang `inventory_failed_dlq`.

### 2. Trên Terminal của Notification Worker:
*   Nhận toàn bộ 5 tin nhắn thuộc mọi sự kiện đơn hàng (`created`, `paid`, `cancelled`).
*   Xử lý thành công 4 đơn (`ORD-101` nhận 2 lần cho 2 sự kiện khác nhau, `ORD-103`, `ORD-104`).
*   Đơn `ORD-102` chứa email `invalid-email` lập tức bị báo lỗi SMTP ảo và kích hoạt `nack` cách ly sang `notification_failed_dlq`.

### 3. Trên RabbitMQ Dashboard (http://localhost:15672):
*   Tại tab **Exchanges**, bạn thấy: `order_events` (Topic), `inventory_dlx` (Direct), và `notification_dlx` (Direct).
*   Tại tab **Queues**, bạn thấy xuất hiện 4 Queue với trạng thái ổn định:
    *   `inventory_tasks` & `notification_tasks` đều trống (đã xử lý xong và gửi `ack`).
    *   `inventory_failed_dlq` chứa **1 tin nhắn lỗi** (chính là gói hàng `ORD-103`).
    *   `notification_failed_dlq` chứa **1 tin nhắn lỗi** (chính là email `ORD-102`).
