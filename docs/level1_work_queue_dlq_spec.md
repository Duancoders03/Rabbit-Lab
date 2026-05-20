# ĐẶC TẢ LỚP HỌC THỰC HÀNH - LEVEL 1: WORK QUEUE & DLQ
## Đề tài: Hệ thống Xuất Báo cáo Doanh thu Bất đồng bộ có Tích hợp Hàng đợi Lỗi (PDF Report Generation with DLQ)

Mục tiêu của bài thực hành này là giúp bạn hiểu và cấu hình hoàn chỉnh mô hình **Work Queue (Task Queue)** tích hợp cơ chế chịu lỗi nâng cao **Dead Letter Queue (DLQ)** trong thực tế. Chúng ta sẽ giải quyết bài toán xử lý tác vụ nặng (heavy computation task) bằng cách đẩy ra nền (background process) thông qua RabbitMQ, đồng thời đảm bảo xử lý tin nhắn lỗi một cách an toàn và chuyên nghiệp.

---

## 🧭 Kiến trúc Hệ thống

Dưới đây là sơ đồ luồng hoạt động của hệ thống, bao gồm cả luồng xử lý thành công và luồng xử lý thất bại chuyển vào hàng đợi lỗi (DLQ):

```mermaid
graph TD
    Client["Web Admin Dashboard"] -->|1. Click Xuất báo cáo| WebAPI["Web API Server / Publisher"]
    WebAPI -->|2. Phản hồi nhanh: Đang xử lý...| Client
    WebAPI -->|3. Đẩy Task dạng JSON| MQ["Main Queue: report_tasks_with_dlq"]
    
    MQ -->|Prefetch: 1| W1["Report Worker 1"]
    MQ -->|Prefetch: 1| W2["Report Worker 2"]
    
    W1 -->|4a. Xử lý Thành công| ACK["channel.ack"]
    ACK -->|Xóa tin nhắn| MQ
    
    W1 -->|4b. Lỗi Logic REP-002| NACK["channel.nack requeue=false"]
    NACK -->|5. Định tuyến qua DLX| DLX(("DLX: report_dlx"))
    DLX -->|Routing Key: report_failed| DLQ["DLQ: report_dlq"]
```

---

## 📝 Yêu cầu Nghiệp vụ (Problem Statement)

1. **Web API Server (Publisher):**
   * Nhận yêu cầu xuất báo cáo gồm các thông tin: `reportId`, `userId`, `year` cần thống kê và `durationMs` giả lập thời gian render.
   * Cấu hình phần hạ tầng lỗi gồm **Dead Letter Exchange (`report_dlx`)** kiểu `direct` và **Dead Letter Queue (`report_dlq`)**, liên kết chúng với nhau thông qua routing key `report_failed`.
   * Khai báo hàng đợi chính **`report_tasks_with_dlq`** và liên kết nó với DLX/DLQ bằng cách thiết lập cấu trúc đối số (arguments):
     * `x-dead-letter-exchange`: `report_dlx`
     * `x-dead-letter-routing-key`: `report_failed`
   * Đẩy 5 yêu cầu xuất báo cáo giả lập lên hàng đợi chính dưới dạng chuỗi JSON.

2. **Report Worker (Consumer):**
   * Lắng nghe hàng đợi chính `report_tasks_with_dlq`.
   * Cấu hình cơ chế **Prefetch = 1** để đảm bảo phân phối tải công bằng (Fair Dispatch), tránh dồn ứ tin nhắn cho một worker.
   * **Cơ chế chịu lỗi & Xử lý lỗi logic (Fault Tolerance & DLQ):**
     * **Trường hợp thông thường (Thành công):** Mô phỏng quá trình render báo cáo PDF mất từ 1s đến 5s (dựa trên `durationMs`). Sau khi hoàn thành thành công, gửi tín hiệu `channel.ack(msg)` thủ công để RabbitMQ xóa tin nhắn khỏi hàng đợi chính.
     * **Trường hợp lỗi logic nghiêm trọng (REP-002):** Worker phát hiện lỗi logic đặc biệt khi xử lý yêu cầu có `reportId === 'REP-002'`. Worker sẽ gọi `channel.nack(msg, false, false)` (requeue = false). RabbitMQ sẽ tự động định tuyến tin nhắn hỏng này sang hàng đợi lỗi `report_dlq` để quản trị viên đối soát sau này.

---

## 🛠️ Cấu trúc Thư mục Dự án

```text
RabbitMQ/
├── docs/
│   ├── level1_work_queue_dlq_spec.md  (Tài liệu này)
│   ├── rabbitmq_practice_spec.md
│   └── topic_work_queue_dlq_architecture.md
├── .gitignore
├── package.json
└── src/
    └── level1_work_queue_dlq/
        ├── publisher.js       # Giả lập Web API gửi yêu cầu xuất báo cáo kèm cấu hình DLQ
        └── worker.js          # Dịch vụ nền nhận task, render PDF và xử lý lỗi logic sang DLQ
```

---

## 💻 Chi tiết Triển khai Code Thực tế

### 1. File Publisher (`src/level1_work_queue_dlq/publisher.js`)
* Khai báo kết nối, tạo channel.
* Thiết lập hệ thống Exchange và Queue phụ trách DLQ: `report_dlx` (Direct Exchange), `report_dlq` (Queue), liên kết qua Routing Key `report_failed`.
* Khai báo Queue chính `report_tasks_with_dlq` có thiết lập các đối số trỏ về DLX và Routing Key lỗi.
* Gửi 5 yêu cầu thử nghiệm: `REP-001` đến `REP-005` (trong đó `REP-002` là task chứa lỗi logic để test DLQ).

### 2. File Worker (`src/level1_work_queue_dlq/worker.js`)
* Thiết lập cấu trúc hạ tầng tương tự Publisher để đảm bảo tính bất biến (Idempotent).
* Cài đặt `channel.prefetch(1)`.
* Đăng ký consume với `noAck: false` (bắt buộc xác nhận thủ công).
* Kiểm tra tin nhắn:
  * Nếu gặp `REP-002`, giả lập phát hiện lỗi và gọi `channel.nack(msg, false, false)` để RabbitMQ tự động đẩy sang DLQ.
  * Nếu là các mã báo cáo khác, xử lý hoàn tất sau `durationMs` giây và gọi `channel.ack(msg)`.

---

## 🎯 Kịch bản Chạy thử nghiệm để Kiểm chứng

### Thử nghiệm 1: Kiểm thử Luồng Thành công & Phân phối Tải công bằng (Fair Dispatch)
* **Cách làm:** Mở 2 cửa sổ Terminal chạy song song 2 Worker:
  ```bash
  node src/level1_work_queue_dlq/worker.js
  ```
* **Chạy Publisher:** Ở cửa sổ thứ 3, chạy:
  ```bash
  node src/level1_work_queue_dlq/publisher.js
  ```
* **Kết quả mong muốn:** 5 task được chia đều cho 2 Worker dựa trên tốc độ xử lý thực tế (Worker nào làm xong trước sẽ nhận task tiếp theo thông qua cơ chế `prefetch(1)`).

### Thử nghiệm 2: Kiểm thử Cơ chế Chịu lỗi & Hàng đợi lỗi (Dead Letter Queue)
* **Cách làm:**
  1. Mở trang quản trị RabbitMQ Management: [http://localhost:15672](http://localhost:15672) để quan sát.
  2. Chạy 1 Worker và chạy Publisher.
  3. Quan sát Terminal của Worker:
     * Các task `REP-001`, `REP-003`, `REP-004`, `REP-005` sẽ thông báo thành công và biến mất khỏi Queue chính.
     * Task `REP-002` sẽ báo lỗi: `❌ [Worker] Phát hiện LỖI LOGIC khi xử lý [REP-002]!` và gửi yêu cầu `nack`.
  4. **Kết quả trên Dashboard:** 
     * Hàng đợi lỗi `report_dlq` xuất hiện 1 tin nhắn (chính là task `REP-002` bị lỗi).
     * Bạn có thể bấm vào `report_dlq` trên giao diện web, chọn **Get Message(s)** để xem nội dung chi tiết tin nhắn bị lỗi mà không lo bị mất mát dữ liệu hoặc làm nghẽn hàng đợi chính.
