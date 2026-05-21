require('dotenv').config();
const express = require('express');
const path = require('path');
const rabbitMQ = require('./config/rabbitmq');
const logger = require('./utils/logger');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());
app.use(express.static(path.join(__dirname, 'publisher', 'public')));

// List of connected SSE clients to receive live logs in browser
let sseClients = [];

// SSE Event Stream for Live Console Logs
app.get('/api/logs', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  sseClients.push(res);
  
  // Welcome log on connect
  res.write(`data: ${JSON.stringify({
    type: 'sys',
    service: 'Event-Bus',
    message: 'Hệ thống bus sự kiện thời gian thực đã đồng bộ với Dashboard.'
  })}\n\n`);

  req.on('close', () => {
    sseClients = sseClients.filter(client => client !== res);
  });
});

// Helper to broadcast log payloads to all SSE connected browsers
function broadcastLog(type, service, message) {
  const payload = { type, service, message };
  const dataString = `data: ${JSON.stringify(payload)}\n\n`;
  sseClients.forEach(client => client.write(dataString));
}

// Endpoint for external workers to report their logs so they render on the HTML dashboard UI
app.post('/api/internal-logs', (req, res) => {
  const { type, service, message } = req.body;
  broadcastLog(type, service, message);
  res.status(200).json({ success: true });
});

// Order Placement and Event publishing endpoint
app.post('/api/orders', async (req, res) => {
  const { customer, email, items, state } = req.body;

  if (!customer || !email) {
    return res.status(400).json({ message: 'Thiếu thông tin khách hàng hoặc email!' });
  }

  const orderId = `ORD-${Math.floor(100000 + Math.random() * 900000)}`;
  const orderTotal = items.length * 1250000; // Mock calculation

  const orderPayload = {
    orderId,
    customer,
    email,
    items,
    total: orderTotal,
    status: state,
    timestamp: new Date().toISOString()
  };

  try {
    const { channel } = await rabbitMQ.connect();
    
    // routing key: order.paid, order.created, order.cancelled, etc.
    const routingKey = `order.${state}`;

    logger.publisher('Order-Service', `Publishing event [${routingKey}] for order: ${orderId}`);
    broadcastLog('pub', 'Order-Service', `Phát sự kiện [${routingKey}] cho đơn hàng: ${orderId} (Tổng: ${orderTotal.toLocaleString()} VND)`);

    const wasPublished = channel.publish(
      rabbitMQ.EXCHANGE_ORDER_EVENTS,
      routingKey,
      Buffer.from(JSON.stringify(orderPayload)),
      {
        persistent: true // Make message persistent for work queues
      }
    );

    if (wasPublished) {
      return res.status(200).json({
        success: true,
        orderId,
        message: `Đơn hàng ${orderId} khởi tạo và đẩy lên RabbitMQ thành công.`
      });
    } else {
      throw new Error('Hàng đợi RabbitMQ đang bị nghẽn không thể nhận message.');
    }

  } catch (error) {
    logger.error('Order-Service', `Lỗi đẩy đơn hàng lên Event Bus: ${error.message}`);
    broadcastLog('err', 'Order-Service', `Lỗi đẩy đơn hàng ${orderId}: ${error.message}`);
    return res.status(500).json({ message: 'Lỗi máy chủ RabbitMQ', error: error.message });
  }
});

// Start Web Store Server
async function startServer() {
  try {
    // Proactively connect and initialize E-commerce Exchanges and Queues on boot
    await rabbitMQ.connect();
    await rabbitMQ.initTopology();

    app.listen(PORT, () => {
      logger.system(`E-Commerce storefront running beautifully on http://localhost:${PORT}`);
    });
  } catch (err) {
    logger.error('SYSTEM', 'Failed to boot E-Commerce Server due to RabbitMQ error.', err);
    process.exit(1);
  }
}

// Graceful Shutdowns
const gracefulExit = async () => {
  logger.system('Shutting down E-Commerce Publisher server...');
  await rabbitMQ.close();
  process.exit(0);
};

process.on('SIGTERM', gracefulExit);
process.on('SIGINT', gracefulExit);

startServer();
