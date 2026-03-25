const amqp = require("amqplib");
const redis = require("redis");

const SCHEDULE_QUEUE = "schedule_queue";
const EXECUTE_QUEUE = "execute_queue";
const REDIS_KEY = "delayed_jobs";
const POLLING_INTERVAL = 1000; 

let connection = null;
let channel = null;
let redisClient = null;

async function connectRabbitMQ() {
  while (true) {
    try {
      const conn = await amqp.connect("amqp://rabbitmq");
      const ch = await conn.createChannel();
      console.log("[SCHEDULER] Connected to RabbitMQ");
      return { conn, ch };
    } catch (err) {
      console.log("[RETRY] RabbitMQ not ready, retrying in 5s...");
      await new Promise(res => setTimeout(res, 5000));
    }
  }
}

async function connectRedis() {
  while (true) {
    try {
      const client = redis.createClient({ url: "redis://redis:6379" });
      await client.connect();
      console.log("[SCHEDULER] Connected to Redis");
      return client;
    } catch (err) {
      console.log("[RETRY] Redis not ready, retrying in 5s...");
      await new Promise(res => setTimeout(res, 5000));
    }
  }
}

async function startScheduler() {
  try {
    redisClient = await connectRedis();
    const { conn, ch } = await connectRabbitMQ();
    
    connection = conn;
    channel = ch;

    await channel.assertQueue(SCHEDULE_QUEUE, { durable: true });
    await channel.assertQueue(EXECUTE_QUEUE, { durable: true });

    channel.prefetch(1);

    // Consume incoming jobs and store them in Redis
    channel.consume(SCHEDULE_QUEUE, async (msg) => {
      try {
        const job = JSON.parse(msg.content.toString());
        const delay = job.runAt - Date.now();

        await redisClient.zAdd(REDIS_KEY, {
          score: job.runAt,
          value: JSON.stringify(job)
        });

        channel.ack(msg);
        console.log(`[SCHEDULED] Job ${job.id} scheduled to run in ${Math.max(0, delay)}ms`);
      } catch (err) {
        console.error("[ERROR] Failed to schedule job:", err);
        channel.nack(msg, false, false);
      }
    });

    // Polling loop to check for ready jobs
    setInterval(async () => {
      try {
        const now = Date.now();

        const jobs = await redisClient.zRange(REDIS_KEY, 0, now, {
          BYSCORE: true
        });

        if (jobs.length > 0) {
          console.log(`[POLL] Found ${jobs.length} job(s) ready to execute`);
        }

        for (const jobStr of jobs) {
          try {
            const job = JSON.parse(jobStr);

            await channel.sendToQueue(EXECUTE_QUEUE, Buffer.from(jobStr), { 
              persistent: true 
            });

            await redisClient.zRem(REDIS_KEY, jobStr);
            console.log(`[RELEASED] Job ${job.id} sent to execution queue`);
          } catch (err) {
            console.error("[ERROR] Failed to release job:", err);
          }
        }
      } catch (err) {
        console.error("[ERROR] Polling error:", err);
      }
    }, POLLING_INTERVAL);

    console.log("[SCHEDULER] Ready and waiting for jobs...");
  } catch (err) {
    console.error("[FATAL] Failed to start scheduler:", err);
    process.exit(1);
  }
}

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log("[SHUTDOWN] Scheduler shutting down gracefully...");
  if (channel) {
    try {
      await channel.close();
    } catch (err) {
      console.error("[ERROR] Error closing RabbitMQ channel:", err);
    }
  }
  if (connection) {
    try {
      await connection.close();
    } catch (err) {
      console.error("[ERROR] Error closing RabbitMQ connection:", err);
    }
  }
  if (redisClient) {
    try {
      await redisClient.quit();
    } catch (err) {
      console.error("[ERROR] Error closing Redis connection:", err);
    }
  }
  process.exit(0);
});

startScheduler().catch(console.error);
