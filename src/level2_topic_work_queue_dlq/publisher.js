const amqp = require('amqplib');

async function publishEvents() {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    const exchangeName = 'order_events';
    
    // 1. Khai báo Topic Exchange chính (Durable = true để bền vững)
    await channel.assertExchange(exchangeName, 'topic', { durable: true });

    // Cấu hình danh sách các sự kiện đơn hàng giả lập gửi lên hệ thống
    const events = [
      {
        routingKey: 'order.event.created',
        payload: { orderId: 'ORD-101', email: 'customer1@gmail.com', items: ['IPHONE-15'], total: 1000 }
      },
      {
        routingKey: 'order.event.created',
        // Gây lỗi gửi email ở Notification Service do email sai định dạng!
        payload: { orderId: 'ORD-102', email: 'invalid-email', items: ['MACBOOK-M3'], total: 2500 }
      },
      {
        routingKey: 'order.event.paid',
        payload: { orderId: 'ORD-101', email: 'customer1@gmail.com', items: ['IPHONE-15'], total: 1000 }
      },
      {
        routingKey: 'order.event.paid',
        // Gây lỗi xử lý kho ở Inventory Service do mã sản phẩm lỗi!
        payload: { orderId: 'ORD-103', email: 'customer3@gmail.com', items: ['ITEM-ERR'], total: 150 }
      },
      {
        routingKey: 'order.event.cancelled',
        payload: { orderId: 'ORD-104', email: 'customer4@gmail.com', items: ['KEYBOARD'], total: 50 }
      }
    ];

    console.log('🚀 [Order Service] Bắt đầu phát các sự kiện Đơn hàng lên Topic Exchange...\n');

    events.forEach((event) => {
      const msgBuffer = Buffer.from(JSON.stringify(event.payload));
      
      // Gửi tin nhắn lên exchange kèm routing key tương ứng
      // persistent: true để đảm bảo tin nhắn không bị mất khi broker restart
      channel.publish(exchangeName, event.routingKey, msgBuffer, { persistent: true });
      
      console.log(` 📥 Đã phát sự kiện [${event.routingKey}] cho đơn hàng [${event.payload.orderId}]`);
    });

    setTimeout(async () => {
      await channel.close();
      await connection.close();
      console.log('\n🏁 [Order Service] Đã phát xong các sự kiện và đóng kết nối.');
      process.exit(0);
    }, 500);

  } catch (error) {
    console.error('❌ Lỗi kết nối gửi sự kiện:', error);
  }
}

publishEvents();
