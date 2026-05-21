require('dotenv').config();
const rabbitMQ = require('../config/rabbitmq');
const logger = require('./logger');

async function auditDLQ() {
  const args = process.argv.slice(2);
  const dlqName = args[0] || 'ecommerce.inventory_failed_dlq';

  logger.system(`--- STARTING DLQ AUDIT FOR: [${dlqName}] ---`);
  logger.system('Fetching and clearing failed messages in the DLQ to inspect failures...');

  try {
    const { channel } = await rabbitMQ.connect();

    // Verify queue exists
    try {
      await channel.checkQueue(dlqName);
    } catch (e) {
      logger.error('Audit-Tool', `Hàng đợi [${dlqName}] không tồn tại trên Broker!`, e);
      await rabbitMQ.close();
      process.exit(1);
    }

    let count = 0;
    
    // Fetch message one by one using channel.get (non-continuous consumer)
    // We fetch, log details including x-death reasons, and auto-ack to clear them from DLQ.
    let msg = await channel.get(dlqName, { noAck: false });
    
    if (!msg) {
      logger.success('Audit-Tool', `Hàng đợi DLQ [${dlqName}] hoàn toàn sạch sẽ! Không tìm thấy lỗi.`);
      await rabbitMQ.close();
      process.exit(0);
    }

    while (msg) {
      count++;
      const content = msg.content.toString();
      const properties = msg.properties;
      const fields = msg.fields;
      
      console.log('\n==================================================');
      console.log(`☠️ THÔNG TIN TIN NHẮN LỖI (DLQ POISON MESSAGE) #${count}`);
      console.log(`  - Exchange Nhận Gốc  : ${fields.exchange}`);
      console.log(`  - Routing Key Gốc    : ${fields.routingKey}`);
      
      // Extract dead-letter metadata added by RabbitMQ broker
      if (properties.headers && properties.headers['x-death']) {
        const deathInfo = properties.headers['x-death'][0];
        console.log(`  - Nguyên Nhân Lỗi    : ${deathInfo.reason}`);
        console.log(`  - Queue Gốc Bị Lỗi   : ${deathInfo.queue}`);
        console.log(`  - Thời Gian Lỗi      : ${deathInfo.time.toString()}`);
      }

      console.log(`  - Nội Dung Payload (Dữ Liệu Khách Hàng) :`);
      try {
        console.dir(JSON.parse(content), { depth: null, colors: true });
      } catch (err) {
        console.log(`    ${content}`);
      }
      console.log('==================================================');

      // Acknowledge the message to clear it from DLQ
      channel.ack(msg);

      // Fetch next message
      msg = await channel.get(dlqName, { noAck: false });
    }

    logger.success('Audit-Tool', `Đã hoàn tất đối soát DLQ. Tổng số tin nhắn lỗi được xử lý và xóa khỏi DLQ: ${count}`);
    await rabbitMQ.close();
    process.exit(0);

  } catch (error) {
    logger.error('Audit-Tool', 'Lỗi nghiêm trọng trong quá trình quét DLQ.', error);
    process.exit(1);
  }
}

auditDLQ();
