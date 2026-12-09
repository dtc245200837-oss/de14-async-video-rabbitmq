const sqlite3 = require('sqlite3').verbose();
const db = new sqlite3.Database('./storage/media_system.db');

db.serialize(() => {
  db.run(`
    CREATE TABLE IF NOT EXISTS videos (
      id TEXT PRIMARY KEY,
      title TEXT,
      original_filename TEXT,
      storage_path TEXT,
      status TEXT DEFAULT 'UPLOADED',
      created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
  `);

  db.run(`
    CREATE TABLE IF NOT EXISTS jobs (
      id TEXT PRIMARY KEY,
      video_id TEXT,
      task_type TEXT,
      status TEXT DEFAULT 'PENDING',
      progress INTEGER DEFAULT 0,
      output_result TEXT,
      created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY (video_id) REFERENCES videos(id)
    )
  `);
});

module.exports = db;
