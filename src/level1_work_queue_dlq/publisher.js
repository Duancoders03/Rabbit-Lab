const amqp = require('amqplib');

async function sendReportTasks() {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    // 1. Cấu hình phần Dead Letter (Hàng đợi lỗi)
    const dlxName = 'report_dlx';
    const dlqName = 'report_dlq';
    const dlRoutingKey = 'report_failed';

    // Khai báo Exchange lỗi và Queue lỗi
    await channel.assertExchange(dlxName, 'direct', { durable: false });
    await channel.assertQueue(dlqName, { durable: false });
    // Liên kết Queue lỗi với Exchange lỗi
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

    const reportRequests = [
      { reportId: 'REP-001', userId: 'USR-99', year: 2021, durationMs: 2000 }, 
      { reportId: 'REP-002', userId: 'USR-45', year: 2022, durationMs: 5000 }, // Tin nhắn sẽ bị lỗi!
      { reportId: 'REP-003', userId: 'USR-12', year: 2023, durationMs: 1000 }, 
      { reportId: 'REP-004', userId: 'USR-88', year: 2024, durationMs: 4000 }, 
      { reportId: 'REP-005', userId: 'USR-33', year: 2025, durationMs: 2000 }  
    ];

    console.log('🚀 [Web API] Đang gửi yêu cầu xuất báo cáo sang Queue có hỗ trợ DLQ...');

    reportRequests.forEach((request) => {
      const message = JSON.stringify(request);
      channel.sendToQueue(mainQueueName, Buffer.from(message));
      console.log(` 📥 Đã nhận yêu cầu xuất báo cáo [${request.reportId}] năm ${request.year} - Chờ xử lý nền...`);
    });

    setTimeout(async () => {
      await channel.close();
      await connection.close();
      console.log('🏁 [Web API] Đã gửi xong và đóng kết nối.');
      process.exit(0);
    }, 500);

  } catch (error) {
    console.error('❌ Lỗi kết nối gửi task:', error);
  }
}

sendReportTasks();
