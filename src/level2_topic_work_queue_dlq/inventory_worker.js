const amqp = require('amqplib');

async function startInventoryWorker() {
  let connection, channel;
  try {
    connection = await amqp.connect('amqp://localhost');
    channel = await connection.createChannel();

    const mainExchange = 'order_events';
    const queueName = 'inventory_tasks';
    const dlxName = 'inventory_dlx';
    const dlqName = 'inventory_failed_dlq';
    const dlRoutingKey = 'failed';
    const bindingKey = 'order.event.paid'; // Dịch vụ kho chỉ nhận đơn hàng đã thanh toán

    // 1. Khai báo hạ tầng DLQ riêng cho Dịch vụ Kho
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

    // 3. Khai báo Topic Exchange chính và liên kết hàng đợi chính vào Exchange này
    await channel.assertExchange(mainExchange, 'topic', { durable: true });
    await channel.bindQueue(queueName, mainExchange, bindingKey);

    // Cấu hình Prefetch = 1 để chia tải công bằng (Fair Dispatch)
    channel.prefetch(1);
    console.log('📦 [Inventory Worker] Đang lắng nghe luồng sự kiện [order.event.paid]...');

    // Đăng ký nhận tin nhắn
    const consumerTag = await channel.consume(queueName, (msg) => {
      if (msg !== null) {
        const order = JSON.parse(msg.content.toString());
        console.log(`\n⏳ [Inventory Worker] Đang kiểm tra & chuẩn bị kho cho đơn hàng [${order.orderId}]...`);

        // Giả lập phát hiện sản phẩm lỗi (mã sản phẩm là ITEM-ERR)
        const hasError = order.items.includes('ITEM-ERR');
        
        if (hasError) {
          setTimeout(() => {
            console.log(`❌ [Inventory Worker] LỖI NGHIỆP VỤ: Đơn hàng [${order.orderId}] chứa sản phẩm lỗi [ITEM-ERR]!`);
            console.log(`➡️ [Inventory Worker] Gửi NACK (requeue=false) để cách ly đơn hàng lỗi sang [inventory_failed_dlq]...`);
            
            // Từ chối nhận và chuyển sang DLQ
            channel.nack(msg, false, false);
          }, 1500);
          return;
        }

        // Xử lý thành công
        setTimeout(() => {
          console.log(`✅ [Inventory Worker] Xuất kho & đóng gói thành công đơn [${order.orderId}] gồm các sản phẩm: [${order.items.join(', ')}]`);
          
          // Xác nhận xử lý thành công
          channel.ack(msg);
        }, 2000);
      }
    }, {
      noAck: false // Đảm bảo xác nhận thủ công
    });

    // --- CẤU HÌNH TẮT ỨNG DỤNG AN TOÀN (GRACEFUL SHUTDOWN) ---
    const shutdown = async (signal) => {
      console.log(`\n🛑 [Inventory Worker] Nhận tín hiệu ${signal}. Đang đóng kết nối an toàn...`);
      // Hủy nhận tin nhắn mới để dừng nhận công việc mới
      if (channel) {
        await channel.cancel(consumerTag.consumerTag);
        await channel.close();
      }
      if (connection) {
        await connection.close();
      }
      console.log('💤 [Inventory Worker] Đã đóng toàn bộ kết nối. Dừng tiến trình.');
      process.exit(0);
    };

    process.on('SIGINT', () => shutdown('SIGINT'));
    process.on('SIGTERM', () => shutdown('SIGTERM'));

  } catch (error) {
    console.error('❌ Lỗi kết nối ở Inventory Worker:', error);
  }
}

startInventoryWorker();
