-- Additive: keeps previous packages, approvals and ambiguous deliveries intact.
CREATE TABLE IF NOT EXISTS channel_images (
  story_id TEXT PRIMARY KEY REFERENCES stories(id),
  state TEXT NOT NULL DEFAULT 'new',
  manifest TEXT NOT NULL,
  image TEXT,
  provider TEXT,
  request_id TEXT,
  error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_jobs (
  story_id TEXT NOT NULL REFERENCES stories(id),
  platform TEXT NOT NULL CHECK(platform IN ('x','instagram','tiktok')),
  state TEXT NOT NULL DEFAULT 'draft',
  draft_message TEXT,
  delivery TEXT NOT NULL DEFAULT 'new',
  lease_until INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  created_at INTEGER NOT NULL,
  approved_at INTEGER,
  PRIMARY KEY(story_id,platform)
);
CREATE TABLE IF NOT EXISTS channel_assets (
  story_id TEXT NOT NULL,
  platform TEXT NOT NULL,
  position INTEGER NOT NULL,
  filename TEXT NOT NULL,
  png BLOB,
  file_id TEXT,
  message_id TEXT,
  PRIMARY KEY(story_id,platform,position),
  FOREIGN KEY(story_id,platform) REFERENCES channel_jobs(story_id,platform)
);
CREATE TABLE IF NOT EXISTS image_provider_budget (
  day TEXT NOT NULL,
  provider TEXT NOT NULL,
  used INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(day,provider)
);
CREATE INDEX IF NOT EXISTS channel_queue ON channel_jobs(state,created_at);

CREATE TABLE IF NOT EXISTS carousel_images (
  image_id TEXT PRIMARY KEY,
  parent_id TEXT REFERENCES stories(id),
  plan_id TEXT NOT NULL DEFAULT '',
  position INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL DEFAULT 'new',
  manifest TEXT NOT NULL,
  image TEXT,
  provider TEXT,
  request_id TEXT,
  error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);


-- Optional news video generation. Runtime also creates these tables additively.
CREATE TABLE IF NOT EXISTS video_jobs(story_id TEXT PRIMARY KEY REFERENCES stories(id),state TEXT NOT NULL DEFAULT 'queued',delivery TEXT NOT NULL DEFAULT 'new',kit TEXT NOT NULL,plan TEXT NOT NULL,image_plan TEXT,audio_day TEXT,draft_message TEXT,message_id TEXT,file_id TEXT,duration REAL,approved_at INTEGER,error TEXT,attempts INTEGER NOT NULL DEFAULT 0,send_attempts INTEGER NOT NULL DEFAULT 0,lease_until INTEGER NOT NULL DEFAULT 0,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS video_audio(story_id TEXT REFERENCES stories(id),position INTEGER,state TEXT NOT NULL DEFAULT 'new',mp3 BLOB,PRIMARY KEY(story_id,position));
CREATE TABLE IF NOT EXISTS video_chunks(story_id TEXT REFERENCES stories(id),position INTEGER,bytes BLOB NOT NULL,PRIMARY KEY(story_id,position));
CREATE TABLE IF NOT EXISTS video_budget(day TEXT PRIMARY KEY,used INTEGER NOT NULL DEFAULT 0,characters INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS motion_sources(story_id TEXT PRIMARY KEY REFERENCES video_jobs(story_id),parent_id TEXT NOT NULL REFERENCES stories(id));
CREATE TABLE IF NOT EXISTS motion_clips(story_id TEXT REFERENCES video_jobs(story_id),position INTEGER,state TEXT NOT NULL DEFAULT 'new',request TEXT,identity TEXT,error TEXT,updated_at INTEGER NOT NULL,PRIMARY KEY(story_id,position));
CREATE TABLE IF NOT EXISTS motion_clip_chunks(story_id TEXT,clip INTEGER,position INTEGER,bytes BLOB NOT NULL,PRIMARY KEY(story_id,clip,position));
CREATE TABLE IF NOT EXISTS motion_budget(day TEXT PRIMARY KEY,used INTEGER NOT NULL DEFAULT 0);
