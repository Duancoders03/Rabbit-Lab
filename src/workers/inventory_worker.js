require('dotenv').config();
const http = require('http');
const rabbitMQ = require('../config/rabbitmq');
const logger = require('../utils/logger');

const WORKER_NAME = 'Inventory_Service_Worker';
const MAX_RETRIES = 3;

const processedOrders = new Set(); // Store processed orderIds for IDEMPOTENCY
const retryTracker = new Map(); // Store retry attempts for exponential backoff

// Sync logs back to the storefront HTML UI dashboard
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
  req.on('error', () => {}); // Silently ignore if publisher server is down
  req.write(payload);
  req.end();
}

async function startWorker() {
  try {
    const { channel } = await rabbitMQ.connect();
    const topology = await rabbitMQ.initTopology();
    const targetQueue = rabbitMQ.QUEUE_INVENTORY;

    // Fair Dispatch: Fetch 1 message at a time
    await channel.prefetch(1);

    logger.system(`${WORKER_NAME} online. Lắng nghe tại queue: [${targetQueue}]...`);
    syncDashboard('sys', 'Worker Kho trực tuyến. Đang lắng nghe luồng order.paid...');

    let consumerTag = null;
    let activeProcessesCount = 0;

    const consumer = await channel.consume(targetQueue, async (msg) => {
      if (!msg) return;

      activeProcessesCount++;
      const order = JSON.parse(msg.content.toString());
      const { orderId, items, customer } = order;

      logger.worker(WORKER_NAME, `Nhận yêu cầu đóng gói đơn hàng: ${orderId}`);
      syncDashboard('wrk', `Nhận đơn hàng ${orderId}: Đang tiến hành chuẩn bị vật tư và trừ kho...`);

      try {
        // --- 1. IDEMPOTENCY CHECK ---
        if (processedOrders.has(orderId)) {
          const idempWarning = `Đơn hàng [${orderId}] đã được đóng gói trước đó! Bỏ qua xử lý trùng lặp.`;
          logger.warning(WORKER_NAME, idempWarning);
          syncDashboard('warn', idempWarning);
          
          channel.ack(msg);
          activeProcessesCount--;
          return;
        }

        // --- 2. BUSINESS VALIDATION (Simulate system validation crash) ---
        if (!items || items.length === 0) {
          throw new Error('HỆ THỐNG KHO LỖI: Danh sách sản phẩm trống. Không thể đóng gói thùng rỗng!');
        }

        // --- 3. BUSINESS PROCESS SIMULATION ---
        logger.worker(WORKER_NAME, `Đang soạn hàng cho khách: ${customer}. Sản phẩm: [${items.join(', ')}]`);
        
        // Simulate packaging duration
        await new Promise(resolve => setTimeout(resolve, 3000));

        // Mark as processed (Idempotence preservation)
        processedOrders.add(orderId);

        // Acknowledge message delivery
        const successMsg = `Đơn hàng [${orderId}] đã đóng gói xong & chuyển giao cho bưu tá thành công.`;
        logger.success(WORKER_NAME, successMsg);
        syncDashboard('success', successMsg);

        channel.ack(msg);
        retryTracker.delete(orderId);

      } catch (error) {
        // --- 4. EXPONENTIAL BACKOFF RETRY & DLQ ---
        const attempts = (retryTracker.get(orderId) || 0) + 1;
        retryTracker.set(orderId, attempts);

        if (attempts <= MAX_RETRIES) {
          const backoffDelay = attempts * 2000;
          const retryWarning = `Lỗi đóng gói lần ${attempts}/${MAX_RETRIES} cho ${orderId}. Sẽ thử lại sau ${backoffDelay / 1000}s...`;
          
          logger.warning(WORKER_NAME, `${retryWarning} Lỗi chi tiết: ${error.message}`);
          syncDashboard('warn', retryWarning);

          setTimeout(() => {
            channel.nack(msg, false, true); // Requeue to try again
          }, backoffDelay);
        } else {
          // Exceeded maximum retry count -> Route to DLQ
          const dlqMsg = `Fulfillment thất bại liên tục ${MAX_RETRIES} lần đối với ${orderId}. Đang cô lập đơn hàng sang [${rabbitMQ.DLQ_INVENTORY}]!`;
          logger.dlq(WORKER_NAME, dlqMsg);
          syncDashboard('dlq', dlqMsg);

          channel.nack(msg, false, false); // requeue = false -> Routes to DLX/DLQ
          retryTracker.delete(orderId);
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
      logger.system(`${signal} received. Safely stopping Inventory worker...`);
      if (consumerTag) {
        await channel.cancel(consumerTag);
      }

      const checkActiveJobs = setInterval(async () => {
        if (activeProcessesCount === 0) {
          clearInterval(checkActiveJobs);
          logger.system('Clean shutdown completed for Inventory worker.');
          await rabbitMQ.close();
          process.exit(0);
        } else {
          logger.system(`Waiting for ${activeProcessesCount} active stock packaging tasks to clear...`);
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
    logger.error(WORKER_NAME, 'Critical launch crash in Inventory worker', error);
    process.exit(1);
  }
}

startWorker();
