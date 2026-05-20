# BẢN THIẾT KẾ KIẾN TRÚC: TOPIC EXCHANGE + WORK QUEUE + DLQ
## Kiến trúc phân phối tác vụ và chịu lỗi nâng cao trong Hệ thống Microservices

Sự kết hợp giữa **Topic Exchange**, **Work Queue (Task Queue)** và **Dead Letter Queue (DLQ)** là một mô hình thiết kế (Architecture Pattern) kinh điển và là tiêu chuẩn công nghiệp (Industry Standard) trong các hệ thống phân tán hướng sự kiện (Event-Driven Architecture). Mô hình này giải quyết đồng thời ba bài toán lớn: **Định tuyến linh hoạt (Routing)**, **Khả năng mở rộng (Scalability)**, và **Tính sẵn sàng, tin cậy cao (Reliability/Fault Tolerance)**.

---

## 🧭 1. Tổng quan các Thành phần & Vai trò

Khi tích hợp bộ ba này vào một hệ thống, mỗi thành phần đóng vai trò như một mắt xích chuyên biệt trong dây chuyền xử lý dữ liệu:

```mermaid
graph TD
    %% Publisher Layer
    Publisher["Order Service / Publisher"] -->|1. Phát sự kiện: order.event.paid| TopicEx(("Topic Exchange: order_events"))

    %% Routing Layer to Work Queue 1 (Inventory)
    TopicEx -->|Định tuyến qua Routing Key: order.event.paid| Q_Inventory["Work Queue: inventory_tasks"]
    
    %% Routing Layer to Work Queue 2 (Notification)
    TopicEx -->|Định tuyến qua Wildcard Key: order.event.*| Q_Notify["Work Queue: notification_tasks"]

    %% Work Queue 1 - Parallel Workers
    subgraph "Dịch vụ Kho (Inventory Service)"
        Q_Inventory -->|Prefetch: 1| Worker_Inv1["Inventory Worker 1"]
        Q_Inventory -->|Prefetch: 1| Worker_Inv2["Inventory Worker 2"]
        
        Worker_Inv1 -->|Xử lý Lỗi / nack requeue=false| DLX_Inv(("DLX: inventory_dlx"))
        DLX_Inv -->|Routing Key: failed| Q_Inv_DLQ["DLQ: inventory_failed_dlq"]
    end

    %% Work Queue 2 - Parallel Workers
    subgraph "Dịch vụ Thông báo (Notification Service)"
        Q_Notify -->|Prefetch: 1| Worker_Not1["Notify Worker 1"]
        Q_Notify -->|Prefetch: 1| Worker_Not2["Notify Worker 2"]
        
        Worker_Not1 -->|Xử lý Lỗi / nack requeue=false| DLX_Not(("DLX: notification_dlx"))
        DLX_Not -->|Routing Key: failed| Q_Not_DLQ["DLQ: notification_failed_dlq"]
    end
```

### 1.1 Topic Exchange (Lớp định tuyến)
* **Khái niệm:** Là một sàn giao dịch tin nhắn (Exchange) cực kỳ mạnh mẽ trong RabbitMQ, định tuyến tin nhắn đến các Queue dựa trên sự trùng khớp giữa Routing Key của tin nhắn và Binding Key của Queue thông qua các ký tự đại diện (Wildcards):
  * `*` (dấu sao): Thay thế cho đúng **một** từ.
  * `#` (dấu thăng): Thay thế cho **không hoặc nhiều** từ phân tách bằng dấu chấm.
* **Vai trò:** Giúp tách biệt hoàn toàn (Decouple) dịch vụ gửi tin nhắn khỏi dịch vụ nhận tin nhắn. Dịch vụ gửi (Publisher) chỉ việc ném sự kiện lên Exchange với một Routing Key rõ ràng (ví dụ: `order.event.created`, `user.profile.updated`), không cần biết có bao nhiêu dịch vụ khác đang lắng nghe sự kiện đó.

### 1.2 Work Queue (Lớp xử lý tải song song)
* **Khái niệm:** Là mô hình phân phối tác vụ nền (Task Queue). Mỗi tin nhắn trong hàng đợi chỉ được xử lý bởi **duy nhất một Worker** trong nhóm.
* **Vai trò:** Khi một dịch vụ (ví dụ: Dịch vụ Kho) nhận tin nhắn từ Queue của mình, nó có thể chạy 3 đến 5 bản sao (instances/workers) song song để chia sẻ công việc. 
* **Cơ chế cốt lõi:**
  * **Manual Acknowledgment (`noAck: false`):** Đảm bảo tin nhắn chỉ bị xóa khỏi Queue khi Worker đã xử lý hoàn tất và gửi tín hiệu `ack` về RabbitMQ. Nếu worker bị tắt đột ngột (Crash, Out of Memory), tin nhắn sẽ được Requeue tự động để worker khác xử lý tiếp.
  * **Prefetch Limit (`prefetch(1)`):** Báo cho RabbitMQ chỉ phân phối tin nhắn tiếp theo khi Worker đã xử lý xong và gửi `ack` cho tin nhắn trước đó (Fair Dispatch).

### 1.3 Dead Letter Queue - DLQ (Lớp cách ly sự cố)
* **Khái niệm:** Là một hàng đợi đặc biệt chuyên dùng để chứa các tin nhắn bị lỗi logic nghiêm trọng hoặc vượt quá số lần thử lại (Poison Messages).
* **Cơ chế hoạt động:** Hàng đợi chính được cấu hình tham số `x-dead-letter-exchange` trỏ về một Exchange lỗi (DLX). Khi Worker gọi `channel.nack(msg, false, false)` (từ chối nhận và không xếp hàng lại), RabbitMQ sẽ chuyển tin nhắn đó sang DLX lỗi và định tuyến thẳng vào DLQ.
* **Vai trò:** Cách ly tin nhắn hỏng để tránh gây treo, nghẽn hàng đợi chính, đồng thời giữ lại dữ liệu lỗi phục vụ cho việc phân tích và khắc phục thủ công (Audit & Recovery).

---

## 📊 2. Bảng Đối chiếu: Có DLQ vs Không có DLQ trong dự án thực tế

| Tiêu chí so sánh | Hệ thống KHÔNG sử dụng DLQ | Hệ thống CÓ tích hợp DLQ |
| :--- | :--- | :--- |
| **Gặp Poison Message (Tin nhắn lỗi logic)** | Worker lỗi liên tục -> Requeue -> Lỗi tiếp -> Tạo thành **vòng lặp vô hạn** làm CPU tăng vọt và treo toàn bộ các tin nhắn bình thường phía sau. | Tin nhắn lỗi lập tức được gửi sang DLQ. Hàng đợi chính được giải phóng và tiếp tục xử lý các tin nhắn đúng. |
| **Khi Worker bị sập hệ thống (Crash)** | Dữ liệu dễ bị mất nếu cấu hình `noAck: true` (tự động xóa khi gửi). | An toàn tuyệt đối nhờ `noAck: false`. Tin nhắn tự động trả lại hàng đợi chính để Worker khác gánh. |
| **Tính độc lập giữa các Service** | Rất thấp. Một dịch vụ lỗi có thể kéo theo các dịch vụ khác bị ảnh hưởng hoặc làm tắc nghẽn luồng truyền tin. | Rất cao. Mỗi dịch vụ tự quản trị Work Queue và DLQ của riêng mình, không ảnh hưởng đến luồng nghiệp vụ chung. |
| **Khả năng giám sát lỗi (Monitoring)** | Cực kỳ khó khăn. Lập trình viên phải mò mẫm trong các file log hàng GB để tìm nguyên nhân tin nhắn bị mất hoặc xử lý lỗi. | Rất dễ dàng. Chỉ cần kiểm tra số lượng Message trong DLQ thông qua trang quản trị RabbitMQ hoặc Prometheus Alert. |

---

## 🛍️ 3. Kịch bản Nghiệp vụ Thực tế: Thương mại Điện tử (E-Commerce)

Hãy phân tích kịch bản khi khách hàng click nút **"Thanh toán"** đơn hàng thành công trên một website thương mại điện tử lớn.

### Luồng Hoạt động Từng Bước:

1. **Phát sự kiện (Publish Event):** Dịch vụ Đơn hàng (`Order Service`) thực hiện trừ tiền thành công. Nó phát ra sự kiện duy nhất vào Topic Exchange `order_events` với Routing Key là `order.event.paid`.
2. **Định tuyến (Routing):**
   * **Dịch vụ Kho (`Inventory Service`):** Cần nhận tin nhắn để trừ kho vật lý và in phiếu đóng gói. Queue `inventory_tasks` liên kết với exchange bằng Binding Key `order.event.paid`.
   * **Dịch vụ Gửi tin (`Notification Service`):** Cần nhận email biên lai và SMS xác nhận. Queue `notification_tasks` liên kết với exchange bằng Binding Key `order.event.*` (Nhận tất cả trạng thái đơn hàng).
3. **Xử lý Song song (Work Queue):**
   * Dịch vụ Kho chạy 3 Worker cùng lắng nghe trên Queue `inventory_tasks`. RabbitMQ dùng thuật toán Round-Robin kết hợp `prefetch(1)` để chia đều các đơn hàng cần đóng gói cho 3 worker này.
4. **Xử lý sự cố (DLQ):**
   * Giả sử email của khách hàng bị sai định dạng dẫn đến hàm gửi mail của `Notification Worker 1` bị quăng lỗi exception liên tục.
   * `Notification Worker 1` bắt lỗi try-catch, xác định đây là lỗi nghiệp vụ không thể tự sửa, lập tức gọi `channel.nack(msg, false, false)`.
   * Tin nhắn lỗi của đơn hàng này lập tức được RabbitMQ đưa sang `notification_failed_dlq`.
   * **Kết quả:** Các mail biên lai của các khách hàng khác vẫn được gửi đi bình thường. Đội ngũ vận hành (Operations) sẽ xem DLQ để sửa email của khách hàng lỗi và bấm nút gửi lại sau.

---

## 💡 4. Các Best Practices "Thực chiến" khi đi làm

Khi thiết kế và phát triển mô hình này trong các dự án thực tế, bạn cần tuân thủ nghiêm ngặt các nguyên tắc sau để hệ thống hoạt động ổn định ở môi trường Production:

### 4.1 Cơ chế Retry tăng dần (Exponential Backoff Retry) trước khi nack về DLQ
* Không nên đẩy ngay tin nhắn sang DLQ ở lần lỗi đầu tiên nếu đó là lỗi tạm thời (ví dụ: mất kết nối Database trong 2 giây, API bên thứ ba bị Timeout).
* **Giải pháp:** Khi gặp lỗi kết nối tạm thời, hãy triển khai cơ chế retry tối đa 3-5 lần, mỗi lần cách nhau một khoảng thời gian tăng dần (ví dụ: lần 1 sau 2s, lần 2 sau 4s, lần 3 sau 8s). Nếu sau tất cả các lần retry vẫn thất bại thì mới chính thức gọi `nack` để chuyển sang DLQ.

### 4.2 Idempotency (Tính bất biến / Trùng lặp tin nhắn)
* Trong hệ thống phân tán, RabbitMQ cam kết nguyên tắc **"At-least-once delivery"** (Tin nhắn được gửi đến ít nhất một lần). Nghĩa là trùng lặp tin nhắn hoàn toàn có thể xảy ra (ví dụ: Worker đã xử lý xong thành công nhưng chưa kịp gửi `ack` thì bị sập mạng, RabbitMQ sẽ Requeue và gửi lại tin nhắn đó cho Worker khác).
* **Giải pháp:** Mọi Consumer/Worker bắt buộc phải có tính **Idempotent**. 
* **Cách triển khai:** Trước khi thực hiện xử lý nghiệp vụ (ví dụ: trừ kho hoặc trừ tiền), Worker phải kiểm tra trạng thái trong Database bằng ID tin nhắn (`reportId`, `orderId`). Nếu ID này đã được xử lý thành công trước đó rồi, Worker chỉ cần gọi `ack` lập tức và bỏ qua xử lý nghiệp vụ để tránh trùng lặp dữ liệu.

### 4.3 Tắt ứng dụng an toàn (Graceful Shutdown)
Khi bạn deploy phiên bản mới của Microservice, hệ thống CI/CD sẽ tắt các Pod/Container cũ để thay bằng Pod mới.
* **Nguy cơ:** Nếu Worker đang xử lý dở một task nặng (ví dụ: render PDF mất 5s) ở giây thứ 3 mà bị tắt ngang xương đột ngột, kết nối sẽ bị đứt.
* **Giải pháp:** Lắng nghe tín hiệu hệ thống (`SIGTERM`/`SIGINT`) trong mã nguồn Node.js để dừng nhận tin nhắn mới (`channel.cancel()`), chờ các tác vụ đang chạy xử lý nốt và gửi `ack` xong, sau đó mới đóng kết nối RabbitMQ và dừng tiến trình.

### 4.4 Thiết lập Cảnh báo & Giám sát DLQ (Monitoring & Alerting)
* DLQ là nơi chứa rác thải lỗi của hệ thống. Nếu không giám sát, DLQ sẽ phình to theo thời gian và bạn sẽ không biết hệ thống đang bị lỗi âm thầm.
* **Giải pháp:** Sử dụng các công cụ giám sát như **Prometheus** kết hợp **RabbitMQ Exporter** và hiển thị lên **Grafana Dashboard**.
* **Ngưỡng cảnh báo:** Thiết lập Alert Rule: *Nếu số lượng tin nhắn trong bất kỳ DLQ nào lớn hơn 5 tin nhắn hoặc giữ nguyên trạng thái không giảm trong vòng 15 phút, lập tức gửi cảnh báo về Telegram/Slack cho đội ngũ kỹ thuật.*
