require('dotenv').config();
const http = require('http');
const rabbitMQ = require('../config/rabbitmq');
const logger = require('../utils/logger');

const WORKER_NAME = 'Notification_Service_Worker';
const MAX_RETRIES = 3;

const processedNotifications = new Set(); // Store processed notification identifiers for IDEMPOTENCY
const retryTracker = new Map();

// Sync worker events back to the publisher to showcase live on HTML dashboard UI
async function syncDashboard(type, message) {
  const payload = JSON.stringify({ type, service: WORKER_NAME, message });
  const options = {
    hostname: 'localhost',
    port: 3000,
    path: '/api/internal-logs',
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Content-Length': Buffer.byteLength(payload)
    }
  };

  const req = http.request(options);
  req.on('error', () => {}); // Silently ignore if Web API server is offline
  req.write(payload);
  req.end();
}

async function startWorker() {
  try {
    const { channel } = await rabbitMQ.connect();
    await rabbitMQ.initTopology();
    const targetQueue = rabbitMQ.QUEUE_NOTIFICATION;

    // Fair Dispatch: Fetch 1 message at a time
    await channel.prefetch(1);

    logger.system(`${WORKER_NAME} online. Lắng nghe tại queue: [${targetQueue}]...`);
    syncDashboard('sys', 'Worker Thông báo trực tuyến. Đang lắng nghe luồng order.*...');

    let consumerTag = null;
    let activeProcessesCount = 0;

    const consumer = await channel.consume(targetQueue, async (msg) => {
      if (!msg) return;

      activeProcessesCount++;
      const order = JSON.parse(msg.content.toString());
      const routingKey = msg.fields.routingKey;
      const { orderId, email, customer, status, total } = order;

      logger.worker(WORKER_NAME, `Nhận sự kiện [${routingKey}] của đơn hàng ${orderId}`);
      syncDashboard('wrk', `Nhận sự kiện [${routingKey}] đơn hàng ${orderId}: Đang định dạng và gửi email...`);

      try {
        // --- 1. IDEMPOTENCY CHECK ---
        const idempotencyKey = `${orderId}_${status}`;
        if (processedNotifications.has(idempotencyKey)) {
          const idempWarning = `Email thông báo cho ${orderId} ở trạng thái [${status}] đã gửi rồi. Bỏ qua trùng lặp.`;
          logger.warning(WORKER_NAME, idempWarning);
          syncDashboard('warn', idempWarning);
          
          channel.ack(msg);
          activeProcessesCount--;
          return;
        }

        // --- 2. BUSINESS VALIDATION (Simulate bad customer input causing crash) ---
        if (!email || email === 'invalid_email_format' || !email.includes('@')) {
          throw new Error(`ĐỊNH DẠNG EMAIL LỖI: Địa chỉ email [${email}] không hợp lệ. Gửi mail thất bại!`);
        }

        // --- 3. BUSINESS LOGIC SIMULATION ---
        let emailBody = '';
        if (status === 'paid') {
          emailBody = `Xác nhận đã thanh toán thành công đơn hàng ${orderId}! Hóa đơn trị giá ${total.toLocaleString()} VND đã được lập.`;
        } else if (status === 'created') {
          emailBody = `Cảm ơn bạn đã khởi tạo đơn hàng ${orderId}! Chúng tôi đang chờ thanh toán để tiến hành fulfillment.`;
        } else {
          emailBody = `Cập nhật trạng thái mới cho đơn hàng ${orderId}: Trạng thái hiện tại là [${status}].`;
        }

        logger.worker(WORKER_NAME, `Đang gửi mail tới [${customer}] (${email})`);
        logger.worker(WORKER_NAME, `Nội dung thư: "${emailBody}"`);

        // Simulate mail delivery delay
        await new Promise(resolve => setTimeout(resolve, 1500));

        // Mark as processed (Idempotence preservation)
        processedNotifications.add(idempotencyKey);

        // Acknowledge message delivery
        const successMsg = `Đã gửi thành công email xác nhận cho ${customer} (${email}) về đơn hàng ${orderId}.`;
        logger.success(WORKER_NAME, successMsg);
        syncDashboard('success', successMsg);

        channel.ack(msg);
        retryTracker.delete(idempotencyKey);

      } catch (error) {
        // --- 4. EXPONENTIAL BACKOFF RETRY & DLQ ---
        const idempotencyKey = `${orderId}_${status}`;
        const attempts = (retryTracker.get(idempotencyKey) || 0) + 1;
        retryTracker.set(idempotencyKey, attempts);

        if (attempts <= MAX_RETRIES) {
          const backoffDelay = attempts * 2000;
          const retryWarning = `Lỗi gửi mail lần ${attempts}/${MAX_RETRIES} cho ${orderId}. Sẽ thử lại sau ${backoffDelay / 1000}s...`;
          
          logger.warning(WORKER_NAME, `${retryWarning} Lỗi chi tiết: ${error.message}`);
          syncDashboard('warn', retryWarning);

          setTimeout(() => {
            channel.nack(msg, false, true); // Requeue to try again
          }, backoffDelay);
        } else {
          // Exceeded maximum retry count -> Route to DLQ
          const dlqMsg = `Không thể gửi thông báo email cho ${orderId} sau ${MAX_RETRIES} lần thử lại. Đang cô lập sang [${rabbitMQ.DLQ_NOTIFICATION}]!`;
          logger.dlq(WORKER_NAME, dlqMsg);
          syncDashboard('dlq', dlqMsg);

          channel.nack(msg, false, false); // requeue = false -> Routes to DLX/DLQ
          retryTracker.delete(idempotencyKey);
        }
      } finally {
        activeProcessesCount--;
      }
    }, {
      noAck: false // Explicit manual acknowledgment
    });

    consumerTag = consumer.consumerTag;

    // Graceful Shutdown
    const shutdown = async (signal) => {
      logger.system(`${signal} received. Safely stopping Notification worker...`);
      if (consumerTag) {
        await channel.cancel(consumerTag);
      }

      const checkActiveJobs = setInterval(async () => {
        if (activeProcessesCount === 0) {
          clearInterval(checkActiveJobs);
          logger.system('Clean shutdown completed for Notification worker.');
          await rabbitMQ.close();
          process.exit(0);
        } else {
          logger.system(`Waiting for ${activeProcessesCount} active email dispatching tasks to clear...`);
        }
      }, 1000);

      setTimeout(async () => {
        logger.warning(WORKER_NAME, 'Shutdown timeout. Force exiting.');
        await rabbitMQ.close();
        process.exit(1);
      }, 10000);
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));

  } catch (error) {
    logger.error(WORKER_NAME, 'Critical launch crash in Notification worker', error);
    process.exit(1);
  }
}

startWorker();
