const amqp = require('amqplib');
const logger = require('../utils/logger');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';

class ResilientRabbitMQ {
  constructor() {
    this.connection = null;
    this.channel = null;
    this.isConnecting = false;
    this.reconnectTimeout = 5000;

    // --- HẰNG SỐ CẤU HÌNH HỆ THỐNG E-COMMERCE ---
    this.EXCHANGE_ORDER_EVENTS = 'ecommerce.order_events'; // Topic Exchange chính để phát tán các sự kiện đơn hàng
    
    // --- CẤU HÌNH DỊCH VỤ KHO (INVENTORY SERVICE) ---
    this.QUEUE_INVENTORY = 'ecommerce.inventory_tasks';   // Hàng đợi nhận các tác vụ đóng gói, chuẩn bị hàng
    this.BINDING_INVENTORY = 'order.paid';                 // KHÓA LIÊN KẾT TUYỆT ĐỐI: Chỉ nhận đơn khi thanh toán thành công (order.paid)
    this.DLX_INVENTORY = 'ecommerce.inventory_dlx';       // Sàn giao dịch lỗi riêng của dịch vụ Kho
    this.DLQ_INVENTORY = 'ecommerce.inventory_failed_dlq'; // Hàng đợi chứa đơn hàng bị lỗi đóng gói (Poison Messages)

    // --- CẤU HÌNH DỊCH VỤ THÔNG BÁO (NOTIFICATION SERVICE) ---
    this.QUEUE_NOTIFICATION = 'ecommerce.notification_tasks'; // Hàng đợi nhận tác vụ gửi email, SMS
    this.BINDING_NOTIFICATION = 'order.*';                 // KHÓA LIÊN KẾT WILDCARD (*): Nhận toàn bộ các trạng thái đơn hàng (order.created, order.paid, order.cancelled) vì dịch vụ email cần gửi thông báo cho mọi trạng thái
    this.DLX_NOTIFICATION = 'ecommerce.notification_dlx';     // Sàn giao dịch lỗi riêng của dịch vụ Thông báo
    this.DLQ_NOTIFICATION = 'ecommerce.notification_failed_dlq'; // Hàng đợi chứa thư bị lỗi định dạng hoặc không gửi được
  }

  /**
   * resilient connection to RabbitMQ Broker
   */
  async connect() {
    if (this.connection) return { connection: this.connection, channel: this.channel };
    if (this.isConnecting) {
      await new Promise(resolve => setTimeout(resolve, 1000));
      return this.connect();
    }

    this.isConnecting = true;
    logger.system(`Connecting to RabbitMQ Broker at ${RABBITMQ_URL}...`);

    try {
      this.connection = await amqp.connect(RABBITMQ_URL);
      this.channel = await this.connection.createChannel();

      logger.success('RabbitMQ', 'Connection established and channel opened successfully.');

      this.connection.on('close', (err) => {
        logger.error('RabbitMQ', 'Connection lost.', err);
        this.handleDisconnect();
      });

      this.connection.on('error', (err) => {
        logger.error('RabbitMQ', 'Broker error encountered.', err);
      });

      this.isConnecting = false;
      return { connection: this.connection, channel: this.channel };
    } catch (error) {
      this.isConnecting = false;
      logger.error('RabbitMQ', 'Failed to connect. Retrying in 5 seconds...', error);
      await new Promise(resolve => setTimeout(resolve, this.reconnectTimeout));
      return this.connect();
    }
  }

  handleDisconnect() {
    this.connection = null;
    this.channel = null;
    logger.system('Initiating auto-reconnect sequence in 5 seconds...');
    setTimeout(() => this.connect(), this.reconnectTimeout);
  }

  /**
   * Initializes the entire E-Commerce Topic + Work Queue + DLQ Topology
   */
  async initTopology() {
    const { channel } = await this.connect();
    
    logger.system('Declaring E-Commerce message broker topology...');

    // 1. Declare Topic Exchange for Order Events
    await channel.assertExchange(this.EXCHANGE_ORDER_EVENTS, 'topic', { durable: true });

    // 2. Setup Inventory Infrastructure (Work Queue + DLX + DLQ)
    await channel.assertExchange(this.DLX_INVENTORY, 'direct', { durable: true });
    await channel.assertQueue(this.DLQ_INVENTORY, { durable: true });
    await channel.bindQueue(this.DLQ_INVENTORY, this.DLX_INVENTORY, 'failed');
    
    await channel.assertQueue(this.QUEUE_INVENTORY, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': this.DLX_INVENTORY,
        'x-dead-letter-routing-key': 'failed'
      }
    });
    await channel.bindQueue(this.QUEUE_INVENTORY, this.EXCHANGE_ORDER_EVENTS, this.BINDING_INVENTORY);
    logger.success('RabbitMQ', `Configured Inventory Queue: Bound [${this.QUEUE_INVENTORY}] to exchange via routing key [${this.BINDING_INVENTORY}]`);

    // 3. Setup Notification Infrastructure (Work Queue + DLX + DLQ)
    await channel.assertExchange(this.DLX_NOTIFICATION, 'direct', { durable: true });
    await channel.assertQueue(this.DLQ_NOTIFICATION, { durable: true });
    await channel.bindQueue(this.DLQ_NOTIFICATION, this.DLX_NOTIFICATION, 'failed');

    await channel.assertQueue(this.QUEUE_NOTIFICATION, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': this.DLX_NOTIFICATION,
        'x-dead-letter-routing-key': 'failed'
      }
    });
    await channel.bindQueue(this.QUEUE_NOTIFICATION, this.EXCHANGE_ORDER_EVENTS, this.BINDING_NOTIFICATION);
    logger.success('RabbitMQ', `Configured Notification Queue: Bound [${this.QUEUE_NOTIFICATION}] to exchange via routing key [${this.BINDING_NOTIFICATION}]`);

    logger.success('RabbitMQ', 'E-Commerce system topology declared successfully.');
    return {
      exchange: this.EXCHANGE_ORDER_EVENTS,
      queues: {
        inventory: this.QUEUE_INVENTORY,
        notification: this.QUEUE_NOTIFICATION
      },
      dlqs: {
        inventory: this.DLQ_INVENTORY,
        notification: this.DLQ_NOTIFICATION
      }
    };
  }

  /**
   * Gracefully close connections
   */
  async close() {
    try {
      if (this.channel) {
        await this.channel.close();
      }
      if (this.connection) {
        await this.connection.close();
      }
      logger.success('RabbitMQ', 'Broker connections shut down cleanly.');
    } catch (error) {
      logger.error('RabbitMQ', 'Error closing connection.', error);
    }
  }
}

module.exports = new ResilientRabbitMQ();
