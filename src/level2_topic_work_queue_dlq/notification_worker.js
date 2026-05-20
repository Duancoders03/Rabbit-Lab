const amqp = require('amqplib');

async function startNotificationWorker() {
  let connection, channel;
  try {
    connection = await amqp.connect('amqp://localhost');
    channel = await connection.createChannel();

    const mainExchange = 'order_events';
    const queueName = 'notification_tasks';
    const dlxName = 'notification_dlx';
    const dlqName = 'notification_failed_dlq';
    const dlRoutingKey = 'failed';
    const bindingKey = 'order.event.*'; // Lắng nghe mọi sự kiện đơn hàng (created, paid, cancelled)

    // 1. Khai báo hạ tầng DLQ riêng cho Dịch vụ Thông báo
    await channel.assertExchange(dlxName, 'direct', { durable: true });
    await channel.assertQueue(dlqName, { durable: true });
    await channel.bindQueue(dlqName, dlxName, dlRoutingKey);

    // 2. Khai báo hàng đợi chính và liên kết với DLX lỗi ở trên
    await channel.assertQueue(queueName, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': dlxName,
        'x-dead-letter-routing-key': dlRoutingKey
      }
    });

    // 3. Khai báo Topic Exchange chính và liên kết hàng đợi chính với ký tự đại diện wildcard
    await channel.assertExchange(mainExchange, 'topic', { durable: true });
    await channel.bindQueue(queueName, mainExchange, bindingKey);

    // Cấu hình Prefetch = 1 để chia tải công bằng (Fair Dispatch)
    channel.prefetch(1);
    console.log('✉️ [Notification Worker] Đang lắng nghe luồng sự kiện [order.event.*]...');

    // Đăng ký nhận tin nhắn
    const consumerTag = await channel.consume(queueName, (msg) => {
      if (msg !== null) {
        const order = JSON.parse(msg.content.toString());
        const currentRoutingKey = msg.fields.routingKey;
        
        console.log(`\n⏳ [Notification Worker] Đang chuẩn bị gửi thông báo cho sự kiện [${currentRoutingKey}] đơn hàng [${order.orderId}]...`);

        // Giả lập phát hiện email lỗi (email không hợp lệ)
        const isEmailInvalid = order.email === 'invalid-email';
        
        if (isEmailInvalid) {
          setTimeout(() => {
            console.log(`❌ [Notification Worker] LỖI GỬI TIN: Địa chỉ email [${order.email}] không hợp lệ!`);
            console.log(`➡️ [Notification Worker] Gửi NACK (requeue=false) để đẩy tin nhắn hỏng sang [notification_failed_dlq]...`);
            
            // Từ chối nhận và chuyển sang DLQ
            channel.nack(msg, false, false);
          }, 1000);
          return;
        }

        // Xử lý thành công
        setTimeout(() => {
          let statusMessage = '';
          if (currentRoutingKey === 'order.event.created') {
            statusMessage = `Đơn hàng [${order.orderId}] đã khởi tạo thành công.`;
          } else if (currentRoutingKey === 'order.event.paid') {
            statusMessage = `Thanh toán thành công đơn hàng [${order.orderId}]. Hóa đơn điện tử đã được xuất.`;
          } else if (currentRoutingKey === 'order.event.cancelled') {
            statusMessage = `Đơn hàng [${order.orderId}] đã bị hủy bỏ.`;
          }

          console.log(`✉️ [Notification Worker] Đã gửi Email & SMS đến [${order.email}] với nội dung: "${statusMessage}"`);
          
          // Xác nhận xử lý thành công
          channel.ack(msg);
        }, 1200);
      }
    }, {
      noAck: false // Xác nhận thủ công
    });

    // --- CẤU HÌNH TẮT ỨNG DỤNG AN TOÀN (GRACEFUL SHUTDOWN) ---
    const shutdown = async (signal) => {
      console.log(`\n🛑 [Notification Worker] Nhận tín hiệu ${signal}. Đang đóng kết nối an toàn...`);
      if (channel) {
        await channel.cancel(consumerTag.consumerTag);
        await channel.close();
      }
      if (connection) {
        await connection.close();
      }
      console.log('💤 [Notification Worker] Đã đóng toàn bộ kết nối. Dừng tiến trình.');
      process.exit(0);
    };

    process.on('SIGINT', () => shutdown('SIGINT'));
    process.on('SIGTERM', () => shutdown('SIGTERM'));

  } catch (error) {
    console.error('❌ Lỗi kết nối ở Notification Worker:', error);
  }
}

startNotificationWorker();
