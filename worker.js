const amqp = require('amqplib');
const fs = require('fs');
const path = require('path');
const db = require('./database');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const QUEUE_NAME = 'video_jobs_queue';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function updateJob(jobId, status, progress, result = null) {
  return new Promise((resolve, reject) => {
    db.run(
      `UPDATE jobs SET status = ?, progress = ?, output_result = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`,
      [status, progress, result ? JSON.stringify(result) : null, jobId],
      (err) => (err ? reject(err) : resolve())
    );
  });
}

async function processTask({ jobId, videoId, taskType, inputPath }) {
  console.log(`[Media Worker] Nhan Job ${jobId} | Tac vu: ${taskType}`);
  await updateJob(jobId, 'PROCESSING', 25);
  await sleep(2500);

  await updateJob(jobId, 'PROCESSING', 65);
  await sleep(2500);

  let result = {};
  const stats = fs.existsSync(inputPath) ? fs.statSync(inputPath) : { size: 1024000 };

  if (taskType === 'METADATA') {
    result = { duration: '00:01:30', resolution: '1920x1080', codec: 'H.264', sizeBytes: stats.size };
  } else if (taskType === 'THUMBNAIL') {
    const thumbPath = `storage/processed/thumb-${jobId}.txt`;
    fs.writeFileSync(thumbPath, `Thumbnail extracted for video ${videoId}`);
    result = { thumbnailUrl: `/${thumbPath}`, capturedAt: '00:00:05' };
  } else {
    const outPath = `storage/processed/720p-${path.basename(inputPath)}`;
    if (fs.existsSync(inputPath)) fs.copyFileSync(inputPath, outPath);
    result = { quality: '720p', outputUrl: `/${outPath}` };
  }

  await updateJob(jobId, 'COMPLETED', 100, result);
  db.run(`UPDATE videos SET status = 'PROCESSED' WHERE id = ?`, [videoId]);
  console.log(`[Media Worker] Hoan tat Job ${jobId}`);
}

async function startWorker() {
  while (true) {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      const channel = await conn.createChannel();
      await channel.assertQueue(QUEUE_NAME, { durable: true });
      channel.prefetch(1);
      console.log('[Media Worker] Dang lang nghe RabbitMQ...');

      channel.consume(QUEUE_NAME, async (msg) => {
        if (!msg) return;
        const payload = JSON.parse(msg.content.toString());
        try {
          await processTask(payload);
          channel.ack(msg);
        } catch (err) {
          await updateJob(payload.jobId, 'FAILED', 0, { error: err.message });
          channel.nack(msg, false, false);
        }
      });
      break;
    } catch (err) {
      console.log('[Media Worker] Dang cho RabbitMQ, thu lai sau 3s...');
      await sleep(3000);
    }
  }
}
startWorker();
