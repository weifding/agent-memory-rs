//! SQLite 存储层 — 记忆 CRUD + 向量语义检索

use anyhow::{anyhow, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

use crate::models::{Memory, MemorySearchResult, MemoryStats, Namespace, TextHit};

/// 尚无快照（刚启动）时检索最多等多久：超过即报错，不无限挂起
const SNAPSHOT_WAIT_LIMIT: Duration = Duration::from_secs(300);
/// 快照加载失败后的重试间隔
const SNAPSHOT_RETRY_DELAY: Duration = Duration::from_secs(5);
/// 重载窗口内发生过写入则本次结果作废重读，最多试几轮
const SNAPSHOT_MAX_ATTEMPTS: usize = 3;

/// 检索快照的一行：记忆 + 向量 + 预先小写化的文本。
#[derive(Clone)]
pub struct SnapRow {
    pub memory: Memory,
    /// 没有向量的记忆为空 vec（不参与语义打分）
    pub emb: Vec<f32>,
    content_lower: String,
    summary_lower: String,
}

impl SnapRow {
    fn new(memory: Memory, emb: Vec<f32>) -> Self {
        let content_lower = memory.content.to_lowercase();
        let summary_lower = memory
            .summary
            .as_deref()
            .map(|s| s.to_lowercase())
            .unwrap_or_default();
        Self { memory, emb, content_lower, summary_lower }
    }
}

/// 检索快照状态（get_memory_stats 诊断用）
#[derive(Debug, Clone, serde::Serialize)]
pub struct SnapshotStatus {
    pub loaded: bool,
    pub rows: usize,
    pub age_s: u64,
    pub reloading: bool,
    pub reload_needed: bool,
}

/// 检索快照：全量「记忆 + 向量」常驻内存，启动时加载一次，之后由本进程写入增量维护。
/// 检索路径因此完全不读盘——宿主机内存紧张、page cache 被挤光时，读盘一次要几十秒，
/// 而内存检索是毫秒级（2026-12-17：104 swap 用 17G，search_memory 实测 40~200s）。
struct SnapshotState {
    rows: Option<Arc<Vec<SnapRow>>>,
    /// 快照对应的 PRAGMA data_version；外部进程直写数据库后与当前值不一致 → 重载
    data_version: Option<i64>,
    /// 后台重载进行中（单飞）
    loading: bool,
    /// 需要重载（首次加载 / 外部直写 / 上次失败）
    reload_needed: bool,
    /// 上次加载失败后的最早重试时刻
    retry_at: Option<Instant>,
    loaded_at: Option<Instant>,
}

pub struct SQLiteStorage {
    conn: Mutex<Connection>,
    /// 独立连接跑 WAL checkpoint，避免周期性落盘和读请求抢同一把锁
    ckpt_conn: Mutex<Connection>,
    /// 独立只读连接：加载快照用，重载期间不占主连接（get/store/list 照常）
    read_conn: Mutex<Connection>,
    embedding_dim: usize,
    snapshot: Mutex<SnapshotState>,
    /// 本进程每次写入 +1。重载窗口内发生过写入，则新读到的数据可能不含这笔写入，需要重读
    write_gen: AtomicU64,
    /// 快照状态每次推进 +1；等待首次加载的检索靠它唤醒（watch 不会丢通知）
    snapshot_epoch: watch::Sender<u64>,
}

impl SQLiteStorage {
    pub fn open(db_path: &Path, embedding_dim: usize) -> Result<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let conn = Connection::open(db_path)
            .with_context(|| format!("Failed to open SQLite: {:?}", db_path))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "busy_timeout", 5000i64)?;

        let ckpt_conn = Connection::open(db_path)
            .with_context(|| format!("Failed to open SQLite (checkpoint): {:?}", db_path))?;
        ckpt_conn.pragma_update(None, "busy_timeout", 5000i64)?;

        let read_conn = Connection::open(db_path)
            .with_context(|| format!("Failed to open SQLite (snapshot): {:?}", db_path))?;
        read_conn.pragma_update(None, "busy_timeout", 5000i64)?;

        let storage = Self {
            conn: Mutex::new(conn),
            ckpt_conn: Mutex::new(ckpt_conn),
            read_conn: Mutex::new(read_conn),
            embedding_dim,
            snapshot: Mutex::new(SnapshotState {
                rows: None,
                data_version: None,
                loading: false,
                reload_needed: true,
                retry_at: None,
                loaded_at: None,
            }),
            write_gen: AtomicU64::new(0),
            snapshot_epoch: watch::channel(0).0,
        };
        storage.init_schema()?;
        Ok(storage)
    }

    /// 本进程写入后增量更新快照（不重载）。embedding 为 None 时保留该行已有向量。
    fn snapshot_upsert(&self, memory: Memory, embedding: Option<&[f32]>) {
        let mut st = self.snapshot.lock().unwrap();
        self.write_gen.fetch_add(1, Ordering::SeqCst);
        if let Some(rows) = &mut st.rows {
            let rows = Arc::make_mut(rows);
            let idx = rows.iter().position(|r| r.memory.id == memory.id);
            let emb = match embedding {
                Some(e) => e.to_vec(),
                None => idx.map(|i| rows[i].emb.clone()).unwrap_or_default(),
            };
            let row = SnapRow::new(memory, emb);
            match idx {
                Some(i) => rows[i] = row,
                None => rows.push(row),
            }
        }
    }

    fn snapshot_remove(&self, id: &str) {
        let mut st = self.snapshot.lock().unwrap();
        self.write_gen.fetch_add(1, Ordering::SeqCst);
        if let Some(rows) = &mut st.rows {
            let rows = Arc::make_mut(rows);
            rows.retain(|r| r.memory.id != id);
        }
    }

    fn snapshot_set_embedding(&self, id: &str, embedding: &[f32]) {
        let mut st = self.snapshot.lock().unwrap();
        self.write_gen.fetch_add(1, Ordering::SeqCst);
        if let Some(rows) = &mut st.rows {
            let rows = Arc::make_mut(rows);
            if let Some(r) = rows.iter_mut().find(|r| r.memory.id == id) {
                r.emb = embedding.to_vec();
            }
        }
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS memories (
                id TEXT PRIMARY KEY,
                namespace TEXT NOT NULL DEFAULT 'default',
                content TEXT NOT NULL,
                summary TEXT,
                entities TEXT DEFAULT '[]',
                topics TEXT DEFAULT '[]',
                category TEXT DEFAULT 'fact',
                importance REAL DEFAULT 0.5,
                connections TEXT DEFAULT '[]',
                consolidated INTEGER DEFAULT 0,
                source TEXT DEFAULT 'mcp',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_memories_namespace ON memories(namespace);
            CREATE INDEX IF NOT EXISTS idx_memories_updated_at ON memories(updated_at);

            CREATE TABLE IF NOT EXISTS memory_vectors (
                id TEXT PRIMARY KEY,
                embedding BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS namespaces (
                name TEXT PRIMARY KEY,
                description TEXT DEFAULT '',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS tombstones (
                id TEXT PRIMARY KEY,
                namespace TEXT NOT NULL DEFAULT 'default',
                deleted_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS kv_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            "#,
        )?;
        Ok(())
    }

    // ------------------------------------------------------------------
    // 记忆 CRUD
    // ------------------------------------------------------------------

    pub fn store(&self, memory: &Memory, embedding: Option<&[f32]>) -> Result<String> {
        let conn = self.conn.lock().unwrap();
        let tx = conn.unchecked_transaction()?;

        tx.execute(
            "INSERT OR IGNORE INTO namespaces (name, description, created_at) VALUES (?, '', ?)",
            params![memory.namespace, memory.created_at],
        )?;

        tx.execute(
            r#"INSERT OR REPLACE INTO memories
               (id, namespace, content, summary, entities, topics, category,
                importance, connections, consolidated, source, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"#,
            params![
                memory.id,
                memory.namespace,
                memory.content,
                memory.summary,
                serde_json::to_string(&memory.entities)?,
                serde_json::to_string(&memory.topics)?,
                memory.category,
                memory.importance,
                serde_json::to_string(&memory.connections)?,
                memory.consolidated as i32,
                memory.source,
                memory.created_at,
                memory.updated_at,
            ],
        )?;

        if let Some(emb) = embedding {
            let blob = f32_vec_to_bytes(emb);
            tx.execute(
                "INSERT OR REPLACE INTO memory_vectors (id, embedding) VALUES (?, ?)",
                params![memory.id, blob],
            )?;
        }

        tx.commit()?;
        drop(conn);
        self.snapshot_upsert(memory.clone(), embedding);
        Ok(memory.id.clone())
    }

    pub fn get(&self, id: &str) -> Result<Option<Memory>> {
        let conn = self.conn.lock().unwrap();
        let mem = conn
            .query_row("SELECT * FROM memories WHERE id = ?", params![id], row_to_memory)
            .optional()?;
        Ok(mem)
    }

    pub fn delete(&self, id: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        // 事务化：memories / vectors / tombstones 三步原子完成，防中途失败丢墓碑
        let tx = conn.unchecked_transaction()?;
        let namespace: Option<String> = tx
            .query_row("SELECT namespace FROM memories WHERE id = ?", params![id], |r| {
                r.get(0)
            })
            .optional()?;

        let affected = tx.execute("DELETE FROM memories WHERE id = ?", params![id])?;
        tx.execute("DELETE FROM memory_vectors WHERE id = ?", params![id])?;

        let deleted = affected > 0;
        if deleted {
            let now = chrono::Utc::now().to_rfc3339();
            tx.execute(
                "INSERT OR REPLACE INTO tombstones (id, namespace, deleted_at) VALUES (?, ?, ?)",
                params![id, namespace.unwrap_or_else(|| "default".to_string()), now],
            )?;
        }
        tx.commit()?;
        drop(conn);
        if deleted {
            self.snapshot_remove(id);
        }
        Ok(deleted)
    }

    /// 更新记忆（可选字段），content 变化时需传入 new_embedding 同步更新向量
    pub fn update(
        &self,
        memory_id: &str,
        content: Option<&str>,
        importance: Option<f64>,
        category: Option<&str>,
        new_embedding: Option<&[f32]>,
    ) -> Result<Option<Memory>> {
        let conn = self.conn.lock().unwrap();
        let exists: Option<String> = conn
            .query_row(
                "SELECT id FROM memories WHERE id = ?",
                params![memory_id],
                |r| r.get(0),
            )
            .optional()?;
        if exists.is_none() {
            drop(conn);
            return Ok(None);
        }

        let mut sets: Vec<String> = vec!["updated_at = ?".to_string()];
        let mut vals: Vec<Box<dyn rusqlite::ToSql>> =
            vec![Box::new(chrono::Utc::now().to_rfc3339())];
        if let Some(c) = content {
            sets.push("content = ?".to_string());
            vals.push(Box::new(c.to_string()));
        }
        if let Some(i) = importance {
            sets.push("importance = ?".to_string());
            vals.push(Box::new(i));
        }
        if let Some(cat) = category {
            sets.push("category = ?".to_string());
            vals.push(Box::new(cat.to_string()));
        }

        let sql = format!("UPDATE memories SET {} WHERE id = ?", sets.join(", "));
        let mut stmt = conn.prepare(&sql)?;
        let param_refs: Vec<&dyn rusqlite::ToSql> =
            vals.iter().map(|b| b.as_ref() as &dyn rusqlite::ToSql).collect();
        let mut final_params: Vec<&dyn rusqlite::ToSql> = param_refs;
        final_params.push(&memory_id);
        stmt.execute(final_params.as_slice())?;
        drop(stmt);

        if let Some(emb) = new_embedding {
            let blob = f32_vec_to_bytes(emb);
            conn.execute(
                "INSERT OR REPLACE INTO memory_vectors (id, embedding) VALUES (?, ?)",
                params![memory_id, blob],
            )?;
        }
        drop(conn);
        let updated = match self.get(memory_id)? {
            Some(m) => m,
            None => return Ok(None),
        };
        self.snapshot_upsert(updated.clone(), new_embedding);
        Ok(Some(updated))
    }

    /// 列表查询（namespace 可为 None = 全部命名空间）
    pub fn list_filtered(
        &self,
        namespace: Option<&str>,
        category: Option<&str>,
        limit: i32,
        offset: i32,
    ) -> Result<Vec<Memory>> {
        let conn = self.conn.lock().unwrap();
        let mut sql = String::from("SELECT * FROM memories WHERE 1=1");
        let mut params_vec: Vec<String> = Vec::new();
        if let Some(ns) = namespace {
            sql.push_str(" AND namespace = ?");
            params_vec.push(ns.to_string());
        }
        if let Some(cat) = category {
            sql.push_str(" AND category = ?");
            params_vec.push(cat.to_string());
        }
        sql.push_str(" ORDER BY created_at DESC LIMIT ? OFFSET ?");
        params_vec.push(limit.to_string());
        params_vec.push(offset.to_string());

        let mut stmt = conn.prepare(&sql)?;
        let param_refs: Vec<&dyn rusqlite::ToSql> =
            params_vec.iter().map(|s| s as &dyn rusqlite::ToSql).collect();
        let rows = stmt.query_map(param_refs.as_slice(), row_to_memory)?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    pub fn list(
        &self,
        namespace: &str,
        limit: i32,
        offset: i32,
        category: Option<&str>,
    ) -> Result<Vec<Memory>> {
        self.list_filtered(Some(namespace), category, limit, offset)
    }

    // ------------------------------------------------------------------
    // 检索快照：加载、重载、增量维护
    // ------------------------------------------------------------------

    /// 看一眼快照：返回 (当前快照, 是否应触发重载)。
    /// 用主连接的 PRAGMA data_version 探测外部进程直写——本进程的写入经同一连接提交，不会改变该值。
    fn peek_snapshot(&self) -> Result<(Option<Arc<Vec<SnapRow>>>, bool)> {
        let version = self.data_version()?;
        let st = self.snapshot.lock().unwrap();
        let changed = match (&st.rows, st.data_version) {
            (Some(_), Some(v)) => v != version,
            _ => true,
        };
        let due = st.retry_at.map_or(true, |t| Instant::now() >= t);
        Ok((st.rows.clone(), (changed || st.reload_needed) && !st.loading && due))
    }

    fn data_version(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.pragma_query_value(None, "data_version", |r| r.get(0))?)
    }

    /// 同步版取快照（测试与 bench 用；请求路径走 [`Self::ensure_snapshot`]）
    fn ensure_snapshot_blocking(&self) -> Result<Arc<Vec<SnapRow>>> {
        let (_, need_reload) = self.peek_snapshot()?;
        if need_reload {
            self.reload_blocking()?;
        }
        self.snapshot
            .lock()
            .unwrap()
            .rows
            .clone()
            .context("检索快照不可用")
    }

    /// 请求路径取快照：已有快照立即返回（需要重载时后台单飞进行，期间照常用旧快照）；
    /// 尚无快照（刚启动）时等待首次加载完成。
    pub async fn ensure_snapshot(self: &Arc<Self>) -> Result<Arc<Vec<SnapRow>>> {
        let mut epoch = self.snapshot_epoch.subscribe();
        let deadline = Instant::now() + SNAPSHOT_WAIT_LIMIT;
        loop {
            let (rows, need_reload) = self.peek_snapshot()?;
            if let Some(rows) = rows {
                if need_reload {
                    self.spawn_reload();
                }
                return Ok(rows);
            }
            if Instant::now() >= deadline {
                return Err(anyhow!("检索快照尚未就绪（数据库读取过慢），请稍后重试"));
            }
            if need_reload {
                self.spawn_reload();
            }
            // 等状态推进；超时兜底轮询，加载失败重试时也不会错过
            let _ = tokio::time::timeout(Duration::from_millis(500), epoch.changed()).await;
        }
    }

    /// 启动后预热：后台把快照读进内存，首个检索不必等
    pub fn warm_snapshot(self: &Arc<Self>) {
        if let Ok((rows, need_reload)) = self.peek_snapshot() {
            if rows.is_none() || need_reload {
                self.spawn_reload();
            }
        }
    }

    /// 后台单飞重载
    fn spawn_reload(self: &Arc<Self>) {
        {
            let mut st = self.snapshot.lock().unwrap();
            if st.loading {
                return;
            }
            st.loading = true;
        }
        let worker = Arc::clone(self);
        let watcher = Arc::clone(self);
        tokio::spawn(async move {
            let started = Instant::now();
            let result = tokio::task::spawn_blocking(move || worker.reload_blocking()).await;
            match result {
                Ok(Ok(rows)) => tracing::info!(
                    target: "storage",
                    rows,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "检索快照已加载"
                ),
                Ok(Err(e)) => tracing::warn!(target: "storage", error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "检索快照加载失败"),
                Err(e) => {
                    // 任务 panic 时 reload_blocking 没机会收尾；不复位的话 loading 永远为 true，再也不重载
                    watcher.reload_aborted();
                    tracing::error!(target: "storage", error = %e, "检索快照加载任务异常退出");
                }
            }
        });
    }

    /// 加载任务异常退出后的复位
    fn reload_aborted(&self) {
        if let Ok(mut st) = self.snapshot.lock() {
            st.loading = false;
            st.reload_needed = true;
            st.retry_at = Some(Instant::now() + SNAPSHOT_RETRY_DELAY);
        }
    }

    /// 重载快照。读到一半若有写入，结果可能过期，届时重读；最终失败则保留旧快照并稍后重试。
    fn reload_blocking(&self) -> Result<usize> {
        let mut last_err = None;
        for attempt in 1..=SNAPSHOT_MAX_ATTEMPTS {
            match self.reload_once() {
                Ok(n) => {
                    self.snapshot_epoch.send_modify(|e| *e += 1);
                    return Ok(n);
                }
                Err(ReloadError::Stale) => {
                    tracing::debug!(target: "storage", attempt, "检索快照加载期间有写入，重读");
                }
                Err(ReloadError::Other(e)) => {
                    last_err = Some(e);
                    break;
                }
            }
        }
        {
            let mut st = self.snapshot.lock().unwrap();
            st.loading = false;
            st.reload_needed = true;
            st.retry_at = Some(Instant::now() + SNAPSHOT_RETRY_DELAY);
        }
        self.snapshot_epoch.send_modify(|e| *e += 1);
        Err(last_err.unwrap_or_else(|| anyhow!("检索快照加载期间数据持续变化，已安排重试")))
    }

    /// 一轮加载：先记下版本号 → 只读连接读全量 → 复核窗口内没有变化才换入
    fn reload_once(&self) -> Result<usize, ReloadError> {
        let version_before = self.data_version().map_err(ReloadError::Other)?;
        let gen_before = self.write_gen.load(Ordering::SeqCst);
        let rows = {
            let conn = self.read_conn.lock().unwrap();
            load_snapshot(&conn).map_err(ReloadError::Other)?
        };
        self.commit_reload(rows, version_before, gen_before)
    }

    /// 换入快照前的复核。外部直写（版本变了）或本进程写入（代数变了）发生在读取窗口内时，
    /// 新读到的数据未必包含它，而它的增量已经打在旧快照上——换入会把它弄丢，所以这一轮作废。
    fn commit_reload(
        &self,
        rows: Vec<SnapRow>,
        version_before: i64,
        gen_before: u64,
    ) -> Result<usize, ReloadError> {
        let mut st = self.snapshot.lock().unwrap();
        let version_after = self.data_version().map_err(ReloadError::Other)?;
        if version_after != version_before || self.write_gen.load(Ordering::SeqCst) != gen_before {
            return Err(ReloadError::Stale);
        }
        let n = rows.len();
        st.rows = Some(Arc::new(rows));
        st.data_version = Some(version_after);
        st.loaded_at = Some(Instant::now());
        st.reload_needed = false;
        st.loading = false;
        st.retry_at = None;
        Ok(n)
    }

    /// 快照状态（诊断用）
    pub fn snapshot_status(&self) -> SnapshotStatus {
        let st = self.snapshot.lock().unwrap();
        SnapshotStatus {
            loaded: st.rows.is_some(),
            rows: st.rows.as_ref().map_or(0, |r| r.len()),
            age_s: st.loaded_at.map_or(0, |t| t.elapsed().as_secs()),
            reloading: st.loading,
            reload_needed: st.reload_needed,
        }
    }

    // ------------------------------------------------------------------
    // 检索（纯内存：输入是快照行，不碰 SQLite）
    // ------------------------------------------------------------------

    /// 余弦相似度 top-k；只给有向量的行打分。
    pub fn search_in(
        rows: &[SnapRow],
        query_embedding: &[f32],
        namespace: Option<&str>,
        category: Option<&str>,
        top_k: usize,
    ) -> Vec<MemorySearchResult> {
        let mut scored: Vec<(f64, &SnapRow)> = rows
            .iter()
            .filter(|r| !r.emb.is_empty())
            .filter(|r| namespace.map_or(true, |ns| r.memory.namespace == ns))
            .filter(|r| category.map_or(true, |cat| r.memory.category == cat))
            .map(|r| (cosine_similarity(query_embedding, &r.emb), r))
            .collect();

        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(top_k);

        scored
            .into_iter()
            .map(|(sim, r)| MemorySearchResult {
                memory: r.memory.clone(),
                similarity: sim,
            })
            .collect()
    }

    /// 字面检索：IP、UUID、主机名、错误码这类精确查找，不走向量。
    /// 大小写不敏感子串（正文 + 摘要），按命中次数降序、其次更新时间。
    pub fn search_text_in(
        rows: &[SnapRow],
        needle: &str,
        namespace: Option<&str>,
        category: Option<&str>,
        limit: usize,
    ) -> Vec<TextHit> {
        let needle_lower = needle.to_lowercase();
        if needle_lower.is_empty() {
            return vec![];
        }
        let mut hits: Vec<TextHit> = rows
            .iter()
            .filter(|r| namespace.map_or(true, |ns| r.memory.namespace == ns))
            .filter(|r| category.map_or(true, |cat| r.memory.category == cat))
            .filter_map(|r| {
                let content_hits = r.content_lower.match_indices(&needle_lower).count();
                let summary_hits = if r.summary_lower.is_empty() {
                    0
                } else {
                    r.summary_lower.match_indices(&needle_lower).count()
                };
                let source = if content_hits > 0 {
                    r.memory.content.as_str()
                } else if summary_hits > 0 {
                    r.memory.summary.as_deref().unwrap_or("")
                } else {
                    return None;
                };
                let snippet = snippet_around(source, &needle_lower, 60).unwrap_or_default();
                Some(TextHit {
                    memory: r.memory.clone(),
                    match_count: content_hits + summary_hits,
                    snippet,
                })
            })
            .collect();
        hits.sort_by(|a, b| {
            b.match_count
                .cmp(&a.match_count)
                .then_with(|| b.memory.updated_at.cmp(&a.memory.updated_at))
        });
        hits.truncate(limit);
        hits
    }

    /// 同步版语义检索（测试与 bench 用；请求路径走 ensure_snapshot + search_in）
    pub fn search(
        &self,
        query_embedding: &[f32],
        namespace: Option<&str>,
        top_k: usize,
        category: Option<&str>,
    ) -> Result<Vec<MemorySearchResult>> {
        let rows = self.ensure_snapshot_blocking()?;
        Ok(Self::search_in(&rows, query_embedding, namespace, category, top_k))
    }

    /// 同步版字面检索（测试用；请求路径走 ensure_snapshot + search_text_in）
    pub fn search_text(
        &self,
        needle: &str,
        namespace: Option<&str>,
        category: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TextHit>> {
        let needle = needle.trim();
        if needle.is_empty() {
            return Ok(vec![]);
        }
        let rows = self.ensure_snapshot_blocking()?;
        Ok(Self::search_text_in(&rows, needle, namespace, category, limit))
    }

    // ------------------------------------------------------------------
    // WAL 维护
    // ------------------------------------------------------------------

    /// 周期性 checkpoint：PASSIVE 不阻塞读写，在独立连接上执行，避免把检索卡在落盘后面。
    /// WAL 模式下数据先写 WAL，只有 checkpoint 后才真正落主库文件——
    /// 容器环境必须周期性执行，避免最新数据长期只存在于 WAL（卷意外即全灭）。
    pub fn checkpoint(&self) -> Result<()> {
        let conn = self.ckpt_conn.lock().unwrap();
        let _ = conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
        })?;
        Ok(())
    }

    /// 退出前 checkpoint：TRUNCATE 截断 WAL 文件（此时已停止接新请求）
    pub fn checkpoint_truncate(&self) -> Result<()> {
        let conn = self.ckpt_conn.lock().unwrap();
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
        })?;
        Ok(())
    }

    // ------------------------------------------------------------------
    // 统计
    // ------------------------------------------------------------------

    pub fn get_stats(&self, namespace: Option<&str>) -> Result<MemoryStats> {
        // 先取快照再拿主连接：别处有「快照锁 → 主连接」的加锁顺序，这里反过来会死锁
        let snapshot = self.snapshot.lock().unwrap().rows.clone();
        let conn = self.conn.lock().unwrap();

        // 计数走内存快照：这是健康检查工具，宿主机内存紧张时下面的 SQL 全表扫描要十几秒。
        // 快照未就绪（刚启动）时退回 SQL。
        if let Some(rows) = &snapshot {
            let mut by_category = HashMap::new();
            let (mut total, mut unconsolidated) = (0i64, 0i64);
            for r in rows
                .iter()
                .filter(|r| namespace.map_or(true, |ns| r.memory.namespace == ns))
            {
                total += 1;
                *by_category.entry(r.memory.category.clone()).or_insert(0) += 1;
                if !r.memory.consolidated {
                    unconsolidated += 1;
                }
            }
            let mut stmt = conn.prepare("SELECT name FROM namespaces ORDER BY name")?;
            let namespaces: Vec<String> = stmt
                .query_map([], |r| r.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(MemoryStats {
                total_memories: total,
                by_category,
                unconsolidated_count: unconsolidated,
                namespaces,
            });
        }

        let (where_clause, ns_param) = if let Some(ns) = namespace {
            ("WHERE namespace = ?".to_string(), Some(ns.to_string()))
        } else {
            (String::new(), None)
        };

        let total: i64 = {
            let sql = format!("SELECT COUNT(*) FROM memories {}", where_clause);
            let mut stmt = conn.prepare(&sql)?;
            if let Some(ns) = &ns_param {
                stmt.query_row(params![ns], |r| r.get(0))?
            } else {
                stmt.query_row([], |r| r.get(0))?
            }
        };

        let mut by_category = HashMap::new();
        {
            let sql = format!("SELECT category, COUNT(*) FROM memories {} GROUP BY category", where_clause);
            let mut stmt = conn.prepare(&sql)?;
            let rows: Vec<(String, i64)> = if let Some(ns) = &ns_param {
                stmt.query_map(params![ns], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })?.collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })?.collect::<Result<Vec<_>, _>>()?
            };
            for (k, v) in rows {
                by_category.insert(k, v);
            }
        }

        let unconsolidated: i64 = {
            let sql = if where_clause.is_empty() {
                "SELECT COUNT(*) FROM memories WHERE consolidated = 0".to_string()
            } else {
                format!("SELECT COUNT(*) FROM memories {} AND consolidated = 0", where_clause)
            };
            let mut stmt = conn.prepare(&sql)?;
            if let Some(ns) = &ns_param {
                stmt.query_row(params![ns], |r| r.get(0))?
            } else {
                stmt.query_row([], |r| r.get(0))?
            }
        };

        let mut stmt = conn.prepare("SELECT name FROM namespaces ORDER BY name")?;
        let namespaces: Vec<String> = stmt
            .query_map([], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(MemoryStats {
            total_memories: total,
            by_category,
            unconsolidated_count: unconsolidated,
            namespaces,
        })
    }

    pub fn list_namespaces(&self) -> Result<Vec<Namespace>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT name, description, created_at FROM namespaces ORDER BY name")?;
        let rows = stmt.query_map([], |r| {
            Ok(Namespace {
                name: r.get(0)?,
                description: r.get(1)?,
                created_at: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// 向量维度（用于生成查询向量，须与写入维度一致）
    pub fn embedding_dim(&self) -> usize {
        self.embedding_dim
    }

    /// 向量条数（stats 用）
    pub fn count_vectors(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.query_row("SELECT COUNT(*) FROM memory_vectors", [], |r| r.get(0))?)
    }

    /// 更新或插入一条记忆的向量嵌入
    pub fn update_embedding(&self, id: &str, embedding: &[f32]) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let blob = f32_vec_to_bytes(embedding);
        conn.execute(
            "INSERT OR REPLACE INTO memory_vectors (id, embedding) VALUES (?, ?)",
            params![id, blob],
        )?;
        drop(conn);
        self.snapshot_set_embedding(id, embedding);
        Ok(())
    }

    // ------------------------------------------------------------------
    // 元数据（向量空间标识等）
    // ------------------------------------------------------------------

    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let v = conn
            .query_row("SELECT value FROM kv_meta WHERE key = ?", params![key], |r| r.get(0))
            .optional()?;
        Ok(v)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta (key, value) VALUES (?, ?)",
            params![key, value],
        )?;
        Ok(())
    }
}

// ------------------------------------------------------------------
// 辅助函数
// ------------------------------------------------------------------

/// 一轮加载失败的原因：读取窗口内有写入（重读即可）或真正出错
#[derive(Debug)]
enum ReloadError {
    Stale,
    Other(anyhow::Error),
}

/// 一次性加载全部「记忆 + 向量」用于检索快照（没有向量的记忆也进快照，供字面检索）
fn load_snapshot(conn: &Connection) -> Result<Vec<SnapRow>> {
    let mut stmt = conn.prepare(
        "SELECT m.id, m.namespace, m.content, m.summary, m.entities, m.topics, \
         m.category, m.importance, m.connections, m.consolidated, m.source, \
         m.created_at, m.updated_at, v.embedding \
         FROM memories m LEFT JOIN memory_vectors v ON v.id = m.id",
    )?;
    let rows = stmt.query_map([], |row| {
        let memory = row_to_memory(row)?;
        let blob: Option<Vec<u8>> = row.get(13)?;
        Ok(SnapRow::new(
            memory,
            blob.map(|b| bytes_to_f32_vec(&b)).unwrap_or_default(),
        ))
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn row_to_memory(row: &rusqlite::Row) -> rusqlite::Result<Memory> {
    let entities_str: String = row.get("entities")?;
    let topics_str: String = row.get("topics")?;
    let connections_str: String = row.get("connections")?;

    Ok(Memory {
        id: row.get("id")?,
        namespace: row.get("namespace")?,
        content: row.get("content")?,
        summary: row.get("summary")?,
        entities: serde_json::from_str(&entities_str).unwrap_or_default(),
        topics: serde_json::from_str(&topics_str).unwrap_or_default(),
        category: row.get("category")?,
        importance: row.get("importance")?,
        connections: serde_json::from_str(&connections_str).unwrap_or_default(),
        consolidated: row.get::<_, i32>("consolidated")? != 0,
        source: row.get("source")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn f32_vec_to_bytes(v: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(v.len() * 4);
    for &x in v {
        bytes.extend_from_slice(&x.to_le_bytes());
    }
    bytes
}

fn bytes_to_f32_vec(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
        .collect()
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut norm_a = 0.0f64;
    let mut norm_b = 0.0f64;
    for i in 0..a.len() {
        let x = a[i] as f64;
        let y = b[i] as f64;
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }
    if norm_a == 0.0 || norm_b == 0.0 {
        return 0.0;
    }
    dot / (norm_a.sqrt() * norm_b.sqrt())
}

/// 大小写不敏感子串定位，返回**字符下标**（不是字节下标，避免中文/emoji 切坏）
fn find_ci(haystack: &str, needle_lower: &str) -> Option<usize> {
    if needle_lower.is_empty() {
        return None;
    }
    let lower: String = haystack.chars().flat_map(|c| c.to_lowercase()).collect();
    let byte_pos = lower.find(needle_lower)?;
    let mut lower_bytes = 0usize;
    for (idx, c) in haystack.chars().enumerate() {
        if lower_bytes >= byte_pos {
            return Some(idx);
        }
        lower_bytes += c.to_lowercase().map(|l| l.len_utf8()).sum::<usize>();
    }
    Some(haystack.chars().count())
}

/// 截取命中位置前后各 ctx 个字符的片段
fn snippet_around(haystack: &str, needle_lower: &str, ctx: usize) -> Option<String> {
    let pos = find_ci(haystack, needle_lower)?;
    let chars: Vec<char> = haystack.chars().collect();
    let start = pos.saturating_sub(ctx);
    let end = (pos + needle_lower.chars().count() + ctx).min(chars.len());
    let mut out = String::new();
    if start > 0 {
        out.push('…');
    }
    out.extend(&chars[start..end]);
    if end < chars.len() {
        out.push('…');
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("am-test-{}.db", uuid::Uuid::new_v4()))
    }

    fn cleanup(path: &Path) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), suffix));
        }
    }

    fn emb_of(text: &str) -> Vec<f32> {
        crate::embedding::pseudo_embedding(text, 8)
    }

    fn new_memory(content: &str, namespace: &str) -> Memory {
        Memory::new(content.to_string(), namespace.to_string(), "fact".to_string())
    }

    #[test]
    fn snippet_keeps_char_boundaries() {
        let hay = "前缀🎉192.168.25.11:80 后缀中文";
        let pos = find_ci(hay, "192.168.25.11").unwrap();
        assert_eq!(hay.chars().nth(pos), Some('1'));
        let snip = snippet_around(hay, "192.168.25.11", 2).unwrap();
        assert!(snip.contains("192.168.25.11"));
        assert!(snip.contains('🎉'));
    }

    #[test]
    fn search_text_finds_literal_and_filters() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("食堂刷卡服务器 192.168.25.11:80 nginx", "ops");
        let b = new_memory("192.168.25.11 出现在另一条 192.168.25.11", "other");
        let c = new_memory("无关记录", "ops");
        for m in [&a, &b, &c] {
            storage.store(m, Some(&emb_of(&m.content))).unwrap();
        }

        let hits = storage.search_text("192.168.25.11", None, None, 10).unwrap();
        assert_eq!(hits.len(), 2);
        // match_count 多的排前面
        assert_eq!(hits[0].memory.id, b.id);
        assert!(hits[0].snippet.contains("192.168.25.11"));

        let hits = storage
            .search_text("192.168.25.11", Some("ops"), None, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, a.id);

        // 大小写不敏感；摘要里的命中也算
        let hits = storage.search_text("NGINX", None, None, 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, a.id);

        // 通配符按字面量处理，不应匹配到所有记录
        assert!(storage.search_text("%", None, None, 10).unwrap().is_empty());
        assert!(storage.search_text("  ", None, None, 10).unwrap().is_empty());
        cleanup(&path);
    }

    #[test]
    fn rows_without_vector_are_found_by_text_but_not_semantically() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let with_vec = new_memory("带向量的记录", "ops");
        storage.store(&with_vec, Some(&emb_of(&with_vec.content))).unwrap();
        let no_vec = new_memory("没有向量的记录 gamma", "ops");
        storage.store(&no_vec, None).unwrap();

        let hits = storage.search_text("gamma", None, None, 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, no_vec.id);

        let hits = storage.search(&emb_of("记录"), None, 10, None).unwrap();
        assert_eq!(hits.len(), 1, "无向量的行不参与语义打分");
        assert_eq!(hits[0].memory.id, with_vec.id);
        cleanup(&path);
    }

    #[test]
    fn snapshot_tracks_writes_updates_and_deletes() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let q = emb_of("alpha");
        assert_eq!(storage.search(&q, None, 10, None).unwrap().len(), 1);

        // 新增后立即可见（增量维护，不重载）
        let b = new_memory("beta 内容", "ops");
        storage.store(&b, Some(&emb_of(&b.content))).unwrap();
        assert_eq!(storage.search(&q, None, 10, None).unwrap().len(), 2);

        // 命名空间过滤
        assert_eq!(storage.search(&q, Some("nope"), 10, None).unwrap().len(), 0);

        // 删除后立即可见
        storage.delete(&a.id).unwrap();
        let hits = storage.search(&q, None, 10, None).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, b.id);
        cleanup(&path);
    }

    #[test]
    fn update_replaces_content_and_keeps_embedding_when_not_reembedded() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 旧内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = storage.ensure_snapshot_blocking().unwrap();

        let new_emb = emb_of("alpha 新内容 gamma");
        storage
            .update(&a.id, Some("alpha 新内容 gamma"), None, None, Some(&new_emb))
            .unwrap();
        assert!(storage.search_text("旧内容", None, None, 10).unwrap().is_empty());
        assert_eq!(storage.search_text("gamma", None, None, 10).unwrap().len(), 1);

        // 只改重要度：正文和向量都保留
        storage.update(&a.id, None, Some(0.9), None, None).unwrap();
        let hits = storage.search(&new_emb, None, 10, None).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, a.id);
        assert!((hits[0].similarity - 1.0).abs() < 1e-6, "向量未被重嵌时应原样保留");
        assert_eq!(hits[0].memory.importance, 0.9);
        cleanup(&path);
    }

    #[test]
    fn own_writes_do_not_reload_but_external_writes_do() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let rows = storage.ensure_snapshot_blocking().unwrap();
        assert_eq!(rows.len(), 1);

        // 本进程写入：增量维护，不应触发重载
        let b = new_memory("beta 内容", "ops");
        storage.store(&b, Some(&emb_of(&b.content))).unwrap();
        let (_, need_reload) = storage.peek_snapshot().unwrap();
        assert!(!need_reload, "本进程写入不应触发重载");
        assert_eq!(storage.ensure_snapshot_blocking().unwrap().len(), 2);

        // 外部进程直写（如 sync_local_to_104.py）：应被探测到并重载
        let ext = Connection::open(&path).unwrap();
        ext.execute(
            "INSERT INTO memories (id, namespace, content, created_at, updated_at) \
             VALUES ('ext-1', 'ops', '外部直入', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let (_, need_reload) = storage.peek_snapshot().unwrap();
        assert!(need_reload, "外部直写应触发重载");
        let rows = storage.ensure_snapshot_blocking().unwrap();
        assert_eq!(rows.len(), 3);
        let (_, need_reload) = storage.peek_snapshot().unwrap();
        assert!(!need_reload, "重载后回到平稳态");

        // 外部删除同样可见
        ext.execute("DELETE FROM memories WHERE id = 'ext-1'", []).unwrap();
        assert_eq!(storage.ensure_snapshot_blocking().unwrap().len(), 2);
        drop(ext);
        cleanup(&path);
    }

    #[test]
    fn stats_from_snapshot_match_sql() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        let mut b = new_memory("beta 内容", "ops");
        b.category = "bugfix".to_string();
        b.consolidated = true;
        let c = new_memory("gamma 内容", "other");
        for m in [&a, &b, &c] {
            storage.store(m, Some(&emb_of(&m.content))).unwrap();
        }

        // 快照未加载时走 SQL；加载后走内存。两条路的数字必须一致
        let sql_all = storage.get_stats(None).unwrap();
        let sql_ops = storage.get_stats(Some("ops")).unwrap();
        assert!(!storage.snapshot_status().loaded);
        let _ = storage.ensure_snapshot_blocking().unwrap();
        let mem_all = storage.get_stats(None).unwrap();
        let mem_ops = storage.get_stats(Some("ops")).unwrap();
        for (x, y) in [(&sql_all, &mem_all), (&sql_ops, &mem_ops)] {
            assert_eq!(x.total_memories, y.total_memories);
            assert_eq!(x.by_category, y.by_category);
            assert_eq!(x.unconsolidated_count, y.unconsolidated_count);
            assert_eq!(x.namespaces, y.namespaces);
        }
        assert_eq!(mem_all.total_memories, 3);
        assert_eq!(mem_all.by_category["bugfix"], 1);
        assert_eq!(mem_ops.total_memories, 2);
        assert_eq!(mem_ops.unconsolidated_count, 1);

        // 写入/删除后计数跟着变
        storage.delete(&a.id).unwrap();
        assert_eq!(storage.get_stats(None).unwrap().total_memories, 2);
        assert_eq!(storage.get_stats(Some("ops")).unwrap().total_memories, 1);
        cleanup(&path);
    }

    #[test]
    fn periodic_checkpoints_do_not_look_like_external_writes() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = storage.ensure_snapshot_blocking().unwrap();
        let need_reload = || storage.peek_snapshot().unwrap().1;

        // 周期性 checkpoint（PASSIVE，每 30s 一次）走另一条连接：不应被当成外部直写，
        // 否则快照每 30 秒白白重载一次
        storage.checkpoint().unwrap();
        assert!(!need_reload(), "空 WAL 上的 checkpoint 不应触发重载");

        // WAL 里有内容时 checkpoint 才有活干
        let b = new_memory("beta 内容", "ops");
        storage.store(&b, Some(&emb_of(&b.content))).unwrap();
        storage.checkpoint().unwrap();
        assert!(!need_reload(), "回填 WAL 的 checkpoint 不应触发重载");

        // 回填之后的下一次写入会重置 WAL（换 salt）。是本连接自己做的，同样不算外部写入
        let c = new_memory("gamma 内容", "ops");
        storage.store(&c, Some(&emb_of(&c.content))).unwrap();
        assert!(!need_reload(), "写入重置 WAL 头不应触发重载");
        storage.checkpoint().unwrap();
        assert!(!need_reload());
        assert_eq!(storage.ensure_snapshot_blocking().unwrap().len(), 3);

        // 退出前的 TRUNCATE checkpoint 会重置 WAL 头，主连接看到的 data_version 随之变化。
        // 它只在进程退出后执行，不影响运行期——所以周期性 checkpoint 必须用 PASSIVE，
        // 改成周期性 TRUNCATE 的话快照会每轮重载一次（这条断言会先失败）。
        storage.checkpoint_truncate().unwrap();
        assert!(need_reload(), "TRUNCATE checkpoint 会改变 data_version");
        assert_eq!(storage.ensure_snapshot_blocking().unwrap().len(), 3);
        cleanup(&path);
    }

    #[test]
    fn write_during_reload_window_is_not_lost() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = storage.ensure_snapshot_blocking().unwrap();

        // 模拟重载窗口内的一次写入：按窗口起点取版本/代数 → 写入（增量打到旧快照）→
        // 用「不含这笔写入」的数据换入
        let version = storage.data_version().unwrap();
        let gen = storage.write_gen.load(Ordering::SeqCst);
        let b = new_memory("窗口内写入", "ops");
        storage.store(&b, Some(&emb_of(&b.content))).unwrap();
        let stale_rows = vec![SnapRow::new(a.clone(), emb_of(&a.content))];
        assert!(matches!(
            storage.commit_reload(stale_rows, version, gen),
            Err(ReloadError::Stale)
        ));
        // 旧快照仍带着这笔写入
        assert_eq!(storage.search_text("窗口内写入", None, None, 10).unwrap().len(), 1);

        // 版本/代数对得上时才换入
        let version = storage.data_version().unwrap();
        let gen = storage.write_gen.load(Ordering::SeqCst);
        let rows = (*storage.ensure_snapshot_blocking().unwrap()).clone();
        assert_eq!(storage.commit_reload(rows, version, gen).unwrap(), 2);
        assert!(!storage.snapshot_status().reload_needed);
        cleanup(&path);
    }

    #[tokio::test]
    async fn ensure_snapshot_waits_for_first_load_and_wakes_all_waiters() {
        let path = temp_db();
        let storage = Arc::new(SQLiteStorage::open(&path, 8).unwrap());
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        assert!(!storage.snapshot_status().loaded, "尚未加载");

        // 多个并发检索在尚无快照时等待同一次后台加载
        let (r1, r2, r3) = tokio::join!(
            storage.ensure_snapshot(),
            storage.ensure_snapshot(),
            storage.ensure_snapshot()
        );
        for rows in [r1.unwrap(), r2.unwrap(), r3.unwrap()] {
            assert_eq!(rows.len(), 1);
        }
        let status = storage.snapshot_status();
        assert!(status.loaded);
        assert!(!status.reloading);
        drop(storage);
        cleanup(&path);
    }
}
