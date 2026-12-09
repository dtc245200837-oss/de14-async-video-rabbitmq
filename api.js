const express = require('express');
const multer = require('multer');
const amqp = require('amqplib');
const { v4: uuidv4 } = require('uuid');
const db = require('./database');

const app = express();
app.use(express.json());
app.use(express.static('public'));
app.use('/storage', express.static('storage'));

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const QUEUE_NAME = 'video_jobs_queue';
let channel;

async function connectRabbitMQ() {
  while (!channel) {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      channel = await conn.createChannel();
      await channel.assertQueue(QUEUE_NAME, { durable: true });
      console.log('[Media API] Ket noi RabbitMQ thanh cong!');
    } catch (err) {
      console.log('[Media API] Dang cho RabbitMQ khoi dong, thu lai sau 3s...');
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
}
connectRabbitMQ();

const storage = multer.diskStorage({
  destination: 'storage/raw/',
  filename: (req, file, cb) => cb(null, `${Date.now()}-${file.originalname}`),
});
const upload = multer({ storage });

app.post('/videos', upload.single('file'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'Vui long chon file video' });
  const videoId = uuidv4();
  const title = req.body.title || req.file.originalname;

  db.run(
    `INSERT INTO videos (id, title, original_filename, storage_path, status) VALUES (?, ?, ?, ?, 'UPLOADED')`,
    [videoId, title, req.file.originalname, req.file.path],
    (err) => {
      if (err) return res.status(500).json({ error: err.message });
      res.status(201).json({ id: videoId, title, original_filename: req.file.originalname, status: 'UPLOADED' });
    }
  );
});

app.post('/videos/:id/jobs', (req, res) => {
  const videoId = req.params.id;
  const taskType = req.body.task_type || 'TRANSCODE_720P';

  db.get(`SELECT * FROM videos WHERE id = ?`, [videoId], (err, video) => {
    if (err) return res.status(500).json({ error: err.message });
    if (!video) return res.status(404).json({ error: 'Khong tim thay video' });

    const jobId = uuidv4();
    db.run(
      `INSERT INTO jobs (id, video_id, task_type, status, progress) VALUES (?, ?, ?, 'PENDING', 0)`,
      [jobId, videoId, taskType],
      (err) => {
        if (err) return res.status(500).json({ error: err.message });
        const payload = { jobId, videoId, taskType, inputPath: video.storage_path };
        channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(payload)), { persistent: true });

        res.status(202).json({ message: 'Da dua job vao RabbitMQ', jobId, videoId, taskType, status: 'PENDING' });
      }
    );
  });
});

app.get('/videos', (req, res) => {
  const { status } = req.query;
  const sql = status ? `SELECT * FROM videos WHERE status = ? ORDER BY created_at DESC` : `SELECT * FROM videos ORDER BY created_at DESC`;
  db.all(sql, status ? [status] : [], (err, rows) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(rows);
  });
});

app.get('/videos/:id', (req, res) => {
  db.get(`SELECT * FROM videos WHERE id = ?`, [req.params.id], (err, video) => {
    if (err) return res.status(500).json({ error: err.message });
    if (!video) return res.status(404).json({ error: 'Khong tim thay video' });
    db.all(`SELECT * FROM jobs WHERE video_id = ? ORDER BY created_at DESC`, [req.params.id], (err, jobs) => {
      res.json({ ...video, jobs });
    });
  });
});

app.get('/jobs/:id', (req, res) => {
  db.get(`SELECT * FROM jobs WHERE id = ?`, [req.params.id], (err, job) => {
    if (err) return res.status(500).json({ error: err.message });
    if (!job) return res.status(404).json({ error: 'Khong tim thay job' });
    res.json({ ...job, output_result: job.output_result ? JSON.parse(job.output_result) : null });
  });
});

app.listen(3000, () => console.log('[Media API] Server dang chay tai http://localhost:3000'));
