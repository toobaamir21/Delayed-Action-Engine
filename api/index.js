const express = require('express')
const app = express()
const PORT = 3000

app.use(express.json());  
const amqp = require("amqplib");

// Single connection to reuse
let connection = null;
let channel = null;

// Job status storage (in production, i'll use Redis or database)
const jobStatus = new Map();

const DEFAULT_DELAY = 10000;

async function getChannel() {
  if (!connection) {
    connection = await amqp.connect("amqp://rabbitmq");
    channel = await connection.createChannel();
    await channel.assertQueue('schedule_queue', { durable: true });
  }
  return channel;
}

app.post("/enqueue", async (req, res) => {
  try {
    const { data, delay = DEFAULT_DELAY, type = "print" } = req.body;
    
    if (!data) {
      return res.status(400).json({ error: "Missing 'data' in request body" });
    }
    
    const jobId = Date.now().toString() + Math.random().toString(36).slice(2, 9);
    const runAt = Date.now() + delay;
    
    const job = {
      id: jobId,
      runAt,
      type,
      payload: data,
      createdAt: Date.now()
    };

    const ch = await getChannel();
    ch.sendToQueue('schedule_queue', Buffer.from(JSON.stringify(job)), {
      persistent: true
    });

    // Track job status
    jobStatus.set(jobId, {
      status: 'queued',
      createdAt: Date.now(),
      scheduledFor: runAt,
      type
    });

    console.log(`[ENQUEUED] Job ${jobId} scheduled for ${new Date(runAt).toISOString()}`);
    res.status(202).json({ 
      status: "queued", 
      jobId,
      scheduledFor: new Date(runAt).toISOString(),
      message: "Job has been queued for execution"
    });
  } catch (err) {
    console.error("[ERROR] Error enqueueing:", err);
    res.status(500).json({ error: "Failed to enqueue job" });
  }
});

app.get("/job/:jobId", (req, res) => {
  const { jobId } = req.params;
  const status = jobStatus.get(jobId);
  
  if (!status) {
    return res.status(404).json({ error: "Job not found" });
  }
  
  res.json({ jobId, ...status });
});


process.on('SIGINT', async () => {
  console.log("[SHUTDOWN] API shutting down gracefully...");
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

app.get("/health", (req, res) => {
  res.status(200).json({
    status: 'OK',
    timestamp: new Date().toISOString(),
    uptime: process.uptime(),
    connectedToRabbitMQ: !!connection && !!channel
  });
});

app.listen(PORT, () => {
  console.log(`[API] Server listening on port ${PORT}`);
});

