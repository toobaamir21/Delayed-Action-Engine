const amqp = require("amqplib");

let connection = null;
let channel = null;

const QUEUE = "execute_queue";

// Job type handlers
const jobHandlers = {
  print: async (payload) => {
    console.log("[JOB_HANDLER] Print job:", payload);
  },
  default: async (payload) => {
    console.log("[JOB_HANDLER] Executing job with payload:", payload);
  }
};

async function executeJob(job) {
  try {
    const handler = jobHandlers[job.type] || jobHandlers.default;
    await handler(job.payload);
    console.log(`[SUCCESS] Job ${job.id} executed successfully`);
    return true;
  } catch (err) {
    console.error(`[ERROR] Job ${job.id} failed:`, err.message);
    return false;
  }
}

async function connectRabbitMQ() {
  while (true) {
    try {
      connection = await amqp.connect("amqp://rabbitmq");
      channel = await connection.createChannel();
      await channel.assertQueue(QUEUE, { durable: true });
      
      console.log("[WORKER] Connected to RabbitMQ, waiting for jobs...");
      
      channel.prefetch(1);
      
      channel.consume(QUEUE, async (msg) => {
        try {
          const job = JSON.parse(msg.content.toString());
          console.log(`[RECEIVED] Job ${job.id}`);
          
          const success = await executeJob(job);
          
          if (success) {
            channel.ack(msg);
          } else {
            // Reject and requeue on failure (after a delay, jobs can be sent to DLQ)
            channel.nack(msg, false, true);
          }
        } catch (err) {
          console.error("[ERROR] Failed to process message:", err);
          channel.nack(msg, false, false);
        }
      });
      
      return;
    } catch (err) {
      console.log("[RETRY] RabbitMQ not ready, retrying in 5s...");
      await new Promise(res => setTimeout(res, 5000));
    }
  }
}

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log("[SHUTDOWN] Worker shutting down gracefully...");
  if (channel) {
    try {
      await channel.close();
    } catch (err) {
      console.error("[ERROR] Error closing channel:", err);
    }
  }
  if (connection) {
    try {
      await connection.close();
    } catch (err) {
      console.error("[ERROR] Error closing connection:", err);
    }
  }
  process.exit(0);
});

(async () => {
  await connectRabbitMQ();
})();
