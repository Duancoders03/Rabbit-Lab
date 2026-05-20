# ĐẶC TẢ THỰC HÀNH RABBITMQ THỰC CHIẾN (PRODUCTION-READY)
## Đề tài: Hệ thống Xử lý & Hoàn tất Đơn hàng Thương mại Điện tử (E-Commerce Fulfillment)

Tài liệu này được biên soạn dưới dạng các **Cấp độ (Levels)** thực hành từ cơ bản đến nâng cao. Chúng tôi đã lược bỏ các phần lý thuyết ít ứng dụng và chỉ tập trung vào **3 Levels cốt lõi sử dụng nhiều nhất trong các dự án thực tế**.

---

## 🧭 Bản đồ Chọn lọc Công nghệ (Hàn lâm vs Thực tế)

| Cấp độ học thuật | Tình trạng thực tế | Giải pháp thay thế / Lý do |
| :--- | :--- | :--- |
| **Tutorial 1: Simple Queue** | ❌ **Hầu như không dùng** | Không có cơ chế bền vững (`durable`) và xác nhận (`ack`) -> rất dễ mất dữ liệu. |
| **Level 1: Work Queues** |  **DÙNG RẤT NHIỀU** | Phân phối các background jobs nặng (gửi mail, render PDF, thanh toán). |
| **Tutorial 3 & 4: Fanout / Direct** | ⚠️ **Ít dùng trực tiếp** | Thường được quy chuẩn về thẳng **Topic Exchange** để thiết kế hệ thống dễ mở rộng. |
| **Level 2: Topics Exchange** |  **DÙNG RẤT NHIỀU** | Xương sống của kiến trúc Microservices Event-Driven (Phát sự kiện trạng thái đơn hàng). |
| **Tutorial 6: RPC Pattern** | ❌ **Tránh sử dụng** | Làm mất tính bất đồng bộ của Message Queue. Thực tế sẽ dùng **gRPC** hoặc **REST API** để giao tiếp đồng bộ. |
| **Level 3: Dead Letter Queue (DLQ)** |  **BẮT BUỘC PHẢI CÓ** | Xử lý lỗi, tránh nghẽn hàng đợi khi message bị lỗi (Poison Message). |

---

## 🛠️ Bước 1: Chuẩn bị & Cài đặt nhanh

### 1. Khởi chạy RabbitMQ (Docker)
Chạy lệnh một dòng dưới đây trong Terminal (CMD/PowerShell) để dựng cụm Broker RabbitMQ có trang quản trị một cách nhanh chóng trên Windows:
```bash
docker run -d --name rabbitmq-ecommerce -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```
> Trực quan hóa hệ thống tại: [http://localhost:15672](http://localhost:15672) (User/Password: `guest` / `guest`).

### 2. Cấu trúc thư mục thực hành tối giản
```text
RabbitMQ/
├── src/
│   ├── level1_work_queue_dlq/    # Xử lý background jobs (Ví dụ: Xuất báo cáo PDF)
│   │   ├── publisher.js
│   │   └── worker.js
│   ├── level2_topic_work_queue_dlq/ # Kiến trúc Event-Driven nâng cao (Topic Exchange + Work Queue + DLQ)
│   │   ├── publisher.js          # Order Service (Phát các sự kiện đơn hàng)
│   │   ├── inventory_worker.js   # Dịch vụ Kho (Lắng nghe order.event.paid)
│   │   └── notification_worker.js # Dịch vụ Thông báo (Lắng nghe order.event.*)
```

---

## 📚 Bước 2: Chi tiết 3 Cấp độ (Levels) Thực hành Thực chiến

---

### 🔥 Level 1: Work Queues (Phân phối Tác vụ Nền - Background Jobs)
* **Tình huống thực tế**: Khi khách hàng click "Thanh toán", Web Server nhận yêu cầu và đẩy một task vào queue `payment_tasks`. Xử lý thanh toán qua ngân hàng mất khoảng 2-5 giây. Chúng ta cần nhiều worker chạy song song để giải quyết lượng đơn hàng lớn vào giờ cao điểm mà không làm treo Web UI của khách hàng.

```mermaid
graph TD
    WebAPI[Web API Server] -->|Đẩy yêu cầu thanh toán| Q[Queue: payment_tasks]
    Q --> Worker1[Payment Worker 1]
    Q --> Worker2[Payment Worker 2]
```

* **Yêu cầu kỹ thuật thực tế (Production-ready)**:
  1. **Không mất tin nhắn**: Khai báo queue `{ durable: true }` và message `{ persistent: true }`.
  2. **Chia việc thông minh (`prefetch(1)`)**: RabbitMQ chỉ giao tin nhắn tiếp theo khi Worker đã xử lý xong và gửi `ack` cho tin nhắn trước đó.
  3. **Xác nhận thủ công (`noAck: false`)**: Chỉ gửi `channel.ack(msg)` khi giao dịch ngân hàng đã ghi nhận thành công. Nếu worker bị sập nguồn đột ngột, tin nhắn tự động được trả lại Queue để worker khác xử lý tiếp.

---

### 🔥 Level 2: Topic Exchange (Kiến trúc Microservices Event-Driven)
* **Tình huống thực tế**: Đây là mô hình được dùng nhiều nhất trong thực tế. Sau khi đơn hàng đã thanh toán thành công, sự kiện `order.event.paid` được kích hoạt. Nhiều dịch vụ khác nhau cần nhận thông tin này để chạy độc lập và không phụ thuộc vào nhau:
  * **Inventory Service (Kho)**: Nhận để đóng gói hàng và trừ kho.
  * **Email Service (Thông báo)**: Nhận để gửi hóa đơn điện tử cho khách.
  * **Analytics Service (Thống kê)**: Nhận để cập nhật doanh thu thời gian thực.

* **Tại sao dùng Topic Exchange?** Giúp định tuyến linh hoạt bằng Wildcard. 
  * Cú pháp Routing Key: `order.event.<trạng_thái>` (Ví dụ: `order.event.created`, `order.event.paid`, `order.event.cancelled`).
  * **Inventory Service** chỉ quan tâm khi đơn đã thanh toán -> Bind queue `inventory_prepare` với key: `order.event.paid`.
  * **Email Service** quan tâm đến mọi trạng thái để gửi mail thông báo -> Bind queue `email_notification` với key: `order.event.*` (dấu `*` đại diện cho chính xác 1 từ).

```mermaid
graph TD
    OrderService[Order Service] -->|Publish order.event.paid| Exchange((order_events - Topic Exchange))
    Exchange -->|order.event.paid| Q_Inventory[Queue: inventory_prepare]
    Exchange -->|order.event.*| Q_Email[Queue: email_notification]
    Q_Inventory --> Service_Inventory[Inventory Service]
    Q_Email --> Service_Email[Email Service]
```

---

### 🔥 Level 3: Dead Letter Queue - DLQ (Quản trị Lỗi & Đối soát)
* **Tình huống thực tế**: Khi Email Service xử lý gửi email hóa đơn ở Level 2, nếu email của khách hàng bị sai định dạng hoặc nhà cung cấp dịch vụ Email (Sendgrid/Mailgun) bị sập. Message đó sẽ bị lỗi liên tục. Nếu cứ để nó tự động thử lại (retry) liên tục, hệ thống sẽ bị treo (gọi là Poison Message).
* **Giải pháp**:
  1. Cấu hình Queue chính (`email_notification`) kết nối với một **Dead Letter Exchange (DLX)** là `notification_dlx`.
  2. Khi Worker gặp lỗi không thể khắc phục hoặc thử lại quá số lần quy định, Worker sẽ gọi `channel.nack(msg, false, false)` (không requeue).
  3. RabbitMQ sẽ tự chuyển message hỏng đó sang **Dead Letter Queue (`email_notification_dlq`)**.
  4. Lập trình viên hoặc Kế toán sẽ chạy một script giám sát kiểm tra các tin nhắn lỗi trong DLQ để sửa tay hoặc bấm nút gửi lại thủ công sau khi hệ thống Email được khôi phục.

```mermaid
graph LR
    MainQueue[Queue: email_notification] -->|Xử lý Lỗi / Reject| DLX((DLX: notification_dlx))
    DLX --> DLQ[Queue: email_notification_dlq]
    DLQ --> AdminUI[Admin Đối soát & Gửi lại]
```

---

## 💡 Các Best Practices Khi Đi Làm

*   **Không bao giờ tự khai báo Queue ở Consumer trên Production**: Luôn thiết lập cấu trúc Exchange & Queue từ trước bằng các tập lệnh khởi tạo hoặc CI/CD pipeline để tránh xung đột cấu hình.
*   **Xử lý Đứt kết nối (Graceful Reconnection):** Kết nối mạng luôn có thể bị chập chờn. Hãy viết code bọc kết nối RabbitMQ có cơ chế tự động kết nối lại (Auto-reconnect).
*   **Idempotency (Tính bất biến):** Hãy luôn đảm bảo Consumer của bạn là Idempotent (nhận cùng 1 tin nhắn nhiều lần cũng không làm sai lệch dữ liệu, ví dụ: kiểm tra xem đơn hàng đã trừ tiền chưa trước khi trừ tiếp).
