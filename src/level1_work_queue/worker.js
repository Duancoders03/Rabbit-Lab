const amqp = require('amqplib');

async function startReportWorker() {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    // 1. Cấu hình phần Dead Letter (khớp hoàn toàn với Publisher)
    const dlxName = 'report_dlx';
    const dlqName = 'report_dlq';
    const dlRoutingKey = 'report_failed';

    await channel.assertExchange(dlxName, 'direct', { durable: false });
    await channel.assertQueue(dlqName, { durable: false });
    await channel.bindQueue(dlqName, dlxName, dlRoutingKey);

    // 2. Khai báo Queue chính kết nối với DLX lỗi ở trên
    const mainQueueName = 'report_tasks_with_dlq';
    await channel.assertQueue(mainQueueName, {
      durable: false,
      arguments: {
        'x-dead-letter-exchange': dlxName,
        'x-dead-letter-routing-key': dlRoutingKey
      }
    });

    channel.prefetch(1);
    console.log('🤖 [Worker] Đang lắng nghe hàng đợi [report_tasks_with_dlq]...');

    // 3. Đăng ký xử lý tin nhắn
    channel.consume(mainQueueName, (msg) => {
      if (msg !== null) {
        const request = JSON.parse(msg.content.toString());
        
        console.log(`\n⏳ [Worker] Bắt đầu xử lý [${request.reportId}] cho user [${request.userId}]...`);

        // GIẢ LẬP LỖI LOGIC: Gặp file REP-002 bị lỗi nghiêm trọng
        if (request.reportId === 'REP-002') {
          setTimeout(() => {
            console.log(`❌ [Worker] Phát hiện LỖI LOGIC khi xử lý [REP-002]!`);
            console.log(`➡️ [Worker] Gửi yêu cầu NACK (requeue=false) để chuyển [REP-002] sang Dead Letter Queue (DLQ) ngay lập tức.`);
            
            // nack(message, multiple, requeue)
            // requeue = false -> Không xếp hàng lại -> RabbitMQ tự đẩy sang DLX/DLQ liên kết
            channel.nack(msg, false, false);
            
          }, 2000);
          return;
        }

        // Xử lý thành công các file khác
        setTimeout(() => {
          console.log(`✅ [Worker] Hoàn tất sinh file [${request.reportId}].pdf thành công.`);
          channel.ack(msg);
        }, request.durationMs);
      }
    }, {
      noAck: false
    });

  } catch (error) {
    console.error('❌ Lỗi kết nối ở Worker:', error);
  }
}

startReportWorker();
