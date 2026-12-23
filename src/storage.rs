//! SQLite 存储层 — 记忆 CRUD + 常驻内存快照
//!
//! 读工具（检索 / 列表 / 详情 / 统计）一律只读内存快照，**请求路径上没有任何 SQL**。
//! SQLite 只在两处被碰：本进程的写入，以及后台的快照加载与外部直写探测。
//! 宿主机内存紧张时，一条冷缓存的 SQL 就能跑几十秒，还会占住主连接——
//! 2026-12-22 实测 `get_memory_stats` 的一条 COUNT 让并发的 search_text 等了 47 秒。

use anyhow::{anyhow, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

use crate::models::{Memory, MemorySearchResult, MemoryStats, Namespace, TextHit};

/// 尚无快照（刚启动）时读工具最多等多久：超过即报错，不无限挂起
const SNAPSHOT_WAIT_LIMIT: Duration = Duration::from_secs(300);
/// 快照加载失败后的重试间隔
const SNAPSHOT_RETRY_DELAY: Duration = Duration::from_secs(5);
/// 重载窗口内发生过写入则本次结果作废重读，最多试几轮
const SNAPSHOT_MAX_ATTEMPTS: usize = 3;
/// 内存里保留多少条最近的分类变更（给 list_categories 回看；完整历史在 category_audit 表）
pub const CATEGORY_CHANGE_RING: usize = 200;
/// SQL IN (...) 每批的 id 数
const ID_CHUNK: usize = 300;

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

/// 读工具用的快照：全部记忆行 + 已登记的命名空间 + kv_meta
pub struct SnapshotView {
    pub rows: Arc<Vec<SnapRow>>,
    pub namespaces: Vec<String>,
    pub meta: HashMap<String, String>,
}

/// 读工具的过滤条件，全部在内存快照上求值。字段为 None = 不限。
#[derive(Debug, Clone, Copy, Default)]
pub struct MemFilter<'a> {
    pub namespace: Option<&'a str>,
    /// 分类，任一命中即可（大小写不敏感）
    pub categories: Option<&'a [String]>,
    /// 归属项目 / 负责人（大小写不敏感，整串相等）
    pub project: Option<&'a str>,
    pub owner: Option<&'a str>,
    /// 标签（大小写不敏感，整串相等）
    pub tag: Option<&'a str>,
    pub min_importance: Option<f64>,
    /// 时间界：与库里的 RFC3339 UTC 时间戳按字符串比较；只写到日的上界含当天
    pub created_after: Option<&'a str>,
    pub created_before: Option<&'a str>,
    pub updated_after: Option<&'a str>,
    pub updated_before: Option<&'a str>,
}

impl MemFilter<'_> {
    pub fn matches(&self, m: &Memory) -> bool {
        fn eq_ci(expected: Option<&str>, actual: Option<&str>) -> bool {
            expected.map_or(true, |e| actual.is_some_and(|a| a.eq_ignore_ascii_case(e)))
        }
        self.namespace.map_or(true, |ns| m.namespace == ns)
            && self
                .categories
                .map_or(true, |cs| cs.iter().any(|c| c.eq_ignore_ascii_case(&m.category)))
            && eq_ci(self.project, m.project.as_deref())
            && eq_ci(self.owner, m.owner.as_deref())
            && self.tag.map_or(true, |t| m.topics.iter().any(|x| x.eq_ignore_ascii_case(t)))
            && self.min_importance.map_or(true, |v| m.importance >= v)
            && in_bound(&m.created_at, self.created_after, self.created_before)
            && in_bound(&m.updated_at, self.updated_after, self.updated_before)
    }
}

/// 时间界的三种写法：只到日（2026-12-10；作上界时含当天）、完整时间戳（Z 与 +00:00 都认）、
/// 其它（认不出就按字符串比较）
enum TimeBound {
    Day(chrono::NaiveDate),
    Instant(chrono::DateTime<chrono::FixedOffset>),
    Raw,
}

fn parse_time_bound(bound: &str) -> TimeBound {
    if let Ok(day) = chrono::NaiveDate::parse_from_str(bound, "%Y-%m-%d") {
        return TimeBound::Day(day);
    }
    if let Ok(time) = chrono::DateTime::parse_from_rfc3339(bound) {
        return TimeBound::Instant(time);
    }
    TimeBound::Raw
}

/// 库里的时间戳能否按 RFC3339 解析。解析不了（外部写入的怪格式）就退回字符串比较
fn parse_stamp(stamp: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(stamp).ok()
}

/// `stamp` 是否落在 [after, before] 内，两端都含。
/// 能解析就按时间比：库里的时间戳是 `…T08:00:00.000000000+00:00`，按字符串比较时
/// `+` 排在 `Z` 前面，调用方给 `…T08:00:00Z` 这种写法会判错。
fn in_bound(stamp: &str, after: Option<&str>, before: Option<&str>) -> bool {
    fn side(stamp: &str, bound: Option<&str>, is_lower: bool) -> bool {
        let Some(bound) = bound else {
            return true;
        };
        let by_bytes = || {
            if is_lower {
                stamp.as_bytes() >= bound.as_bytes()
            } else {
                stamp.as_bytes() <= bound.as_bytes()
            }
        };
        match (parse_time_bound(bound), parse_stamp(stamp)) {
            (TimeBound::Day(day), Some(t)) => {
                let d = t.date_naive();
                if is_lower {
                    d >= day
                } else {
                    d <= day
                }
            }
            (TimeBound::Instant(time), Some(t)) => {
                if is_lower {
                    t >= time
                } else {
                    t <= time
                }
            }
            _ => by_bytes(),
        }
    }
    side(stamp, after, true) && side(stamp, before, false)
}

/// 一次分类变更
#[derive(Debug, Clone, serde::Serialize)]
pub struct CategoryChange {
    pub memory_id: String,
    pub old_category: String,
    pub new_category: String,
    pub changed_at: String,
    /// 谁改的：工具名 + 调用方，如 `merge_category via zcode`
    pub source: String,
}

/// 批量修改的结果
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BulkOutcome {
    /// 传进来的 id 里库里实际存在的条数
    pub matched: usize,
    /// 实际写入的行数
    pub updated: usize,
    /// 其中分类真的变了的条数
    pub category_changed: usize,
    /// 传进来但库里没有的 id
    pub missing: Vec<String>,
}

/// 批量修改的字段。None = 不动；归属字段传空串 = 清空。
#[derive(Debug, Clone, Default)]
pub struct BulkPatch {
    pub category: Option<String>,
    pub project: Option<String>,
    pub owner: Option<String>,
    pub scope: Option<String>,
}

impl BulkPatch {
    pub fn is_empty(&self) -> bool {
        self.category.is_none() && self.project.is_none() && self.owner.is_none() && self.scope.is_none()
    }

    fn push_ownership(
        col: &str,
        v: &Option<String>,
        sets: &mut Vec<String>,
        vals: &mut Vec<Box<dyn rusqlite::ToSql>>,
    ) {
        match v {
            None => {}
            Some(v) if v.is_empty() => sets.push(format!("{col} = NULL")),
            Some(v) => {
                sets.push(format!("{col} = ?"));
                vals.push(Box::new(v.clone()));
            }
        }
    }

    /// 拼 SET 片段（不含 updated_at）
    fn sql(&self) -> (String, Vec<Box<dyn rusqlite::ToSql>>) {
        let mut sets = Vec::new();
        let mut vals: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
        if let Some(c) = &self.category {
            sets.push("category = ?".to_string());
            vals.push(Box::new(c.clone()));
        }
        Self::push_ownership("project", &self.project, &mut sets, &mut vals);
        Self::push_ownership("owner", &self.owner, &mut sets, &mut vals);
        Self::push_ownership("scope", &self.scope, &mut sets, &mut vals);
        (sets.join(", "), vals)
    }
}

/// 单条修改的字段。None = 不动；归属字段传空串 = 清空。
#[derive(Debug, Clone, Default)]
pub struct MemoryPatch {
    pub content: Option<String>,
    pub importance: Option<f64>,
    pub category: Option<String>,
    /// 整体替换标签（存在 topics 列）
    pub tags: Option<Vec<String>>,
    pub project: Option<String>,
    pub owner: Option<String>,
    pub scope: Option<String>,
    /// content 变化时传入新向量；不传则保留原向量
    pub new_embedding: Option<Vec<f32>>,
}

impl MemoryPatch {
    fn sql(&self) -> (String, Vec<Box<dyn rusqlite::ToSql>>) {
        let mut sets = Vec::new();
        let mut vals: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
        if let Some(c) = &self.content {
            sets.push("content = ?".to_string());
            vals.push(Box::new(c.clone()));
        }
        if let Some(i) = self.importance {
            sets.push("importance = ?".to_string());
            vals.push(Box::new(i));
        }
        if let Some(c) = &self.category {
            sets.push("category = ?".to_string());
            vals.push(Box::new(c.clone()));
        }
        if let Some(t) = &self.tags {
            sets.push("topics = ?".to_string());
            vals.push(Box::new(serde_json::to_string(t).unwrap_or_else(|_| "[]".to_string())));
        }
        BulkPatch::push_ownership("project", &self.project, &mut sets, &mut vals);
        BulkPatch::push_ownership("owner", &self.owner, &mut sets, &mut vals);
        BulkPatch::push_ownership("scope", &self.scope, &mut sets, &mut vals);
        (sets.join(", "), vals)
    }
}

/// 一次加载读出来的全部内容
struct Loaded {
    rows: Vec<SnapRow>,
    namespaces: Vec<String>,
    meta: HashMap<String, String>,
}

/// 检索快照状态（诊断用）
#[derive(Debug, Clone, serde::Serialize)]
pub struct SnapshotStatus {
    pub loaded: bool,
    pub rows: usize,
    pub age_s: u64,
    pub reloading: bool,
    pub reload_needed: bool,
}

/// 快照统计（纯内存）
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct SnapshotStats {
    pub total: i64,
    pub by_category: HashMap<String, i64>,
    /// 各命名空间当前的记忆数
    pub by_namespace: HashMap<String, i64>,
    pub unconsolidated: i64,
    /// 有向量的条数
    pub vector_count: i64,
    /// 填了归属字段（project / owner / scope 任一）的条数
    pub with_ownership: i64,
}

/// 常驻内存的快照：启动时加载一次，之后由本进程写入增量维护。
/// 宿主机内存紧张、page cache 被挤光时读盘一次要几十秒到几分钟，而内存读取是毫秒级，
/// 所以读工具必须做到完全不碰 SQLite。
struct SnapshotState {
    rows: Option<Arc<Vec<SnapRow>>>,
    /// 已登记的命名空间（namespaces 表，可能包含已经没有记忆的）
    namespaces: Vec<String>,
    meta: HashMap<String, String>,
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

/// 一轮加载失败的原因：读取窗口内有写入（重读即可）或真正出错
#[derive(Debug)]
enum ReloadError {
    Stale,
    Other(anyhow::Error),
}

pub struct SQLiteStorage {
    conn: Mutex<Connection>,
    /// 独立连接跑 WAL checkpoint，避免周期性落盘和读写抢同一把锁
    ckpt_conn: Mutex<Connection>,
    /// 独立只读连接：加载快照用，重载期间不占主连接
    read_conn: Mutex<Connection>,
    embedding_dim: usize,
    snapshot: Mutex<SnapshotState>,
    /// 本进程每次写入 +1。重载窗口内发生过写入，则新读到的数据可能不含这笔写入，需要重读
    write_gen: AtomicU64,
    /// 快照状态每次推进 +1；等待首次加载的读请求靠它唤醒（watch 不会丢通知）
    snapshot_epoch: watch::Sender<u64>,
    /// 本进程最近做过的分类变更，新的在前
    category_changes: Mutex<VecDeque<CategoryChange>>,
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
                namespaces: Vec::new(),
                meta: HashMap::new(),
                data_version: None,
                loading: false,
                reload_needed: true,
                retry_at: None,
                loaded_at: None,
            }),
            write_gen: AtomicU64::new(0),
            snapshot_epoch: watch::channel(0).0,
            category_changes: Mutex::new(VecDeque::new()),
        };
        storage.init_schema()?;
        Ok(storage)
    }

    // ------------------------------------------------------------------
    // 结构与迁移
    // ------------------------------------------------------------------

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
                category TEXT DEFAULT 'uncategorized',
                importance REAL DEFAULT 0.5,
                connections TEXT DEFAULT '[]',
                consolidated INTEGER DEFAULT 0,
                source TEXT DEFAULT 'mcp',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                project TEXT,
                owner TEXT,
                scope TEXT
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

            -- 分类变更历史：谁、何时、把哪条记忆从什么分类改成什么分类
            CREATE TABLE IF NOT EXISTS category_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                memory_id TEXT NOT NULL,
                old_category TEXT,
                new_category TEXT NOT NULL,
                changed_at TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT 'unknown'
            );
            CREATE INDEX IF NOT EXISTS idx_category_audit_changed_at ON category_audit(changed_at);
            "#,
        )?;
        // 老库补列：归属字段是 2026-12 加的，已有数据的库建表时没有这三列
        let mut stmt = conn.prepare("PRAGMA table_info(memories)")?;
        let existing: HashSet<String> = stmt
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<_, _>>()?;
        drop(stmt);
        for col in ["project", "owner", "scope"] {
            if !existing.contains(col) {
                conn.execute_batch(&format!("ALTER TABLE memories ADD COLUMN {col} TEXT;"))?;
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // 快照的增量维护（本进程写入后调用）
    // ------------------------------------------------------------------

    /// 在快照锁内做一次修改，并推进写入代数
    fn snapshot_apply(&self, f: impl FnOnce(&mut SnapshotState)) {
        let mut st = self.snapshot.lock().unwrap();
        self.write_gen.fetch_add(1, Ordering::SeqCst);
        f(&mut st);
    }

    /// 往快照里放一行（有则替换）。embedding 为 None 时保留该行已有向量。
    fn upsert_in(st: &mut SnapshotState, memory: Memory, embedding: Option<&[f32]>) {
        let namespace = memory.namespace.clone();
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
        if !st.namespaces.contains(&namespace) {
            st.namespaces.push(namespace);
            st.namespaces.sort();
        }
    }

    fn snapshot_remove(&self, id: &str) {
        self.snapshot_apply(|st| {
            if let Some(rows) = &mut st.rows {
                let rows = Arc::make_mut(rows);
                rows.retain(|r| r.memory.id != id);
            }
        });
    }

    /// 记一笔分类变更：写审计表（调用方负责放在事务里）+ 进内存环形缓冲
    fn audit_category_changes(
        db: &Connection,
        changes: &[(String, String, String)],
        changed_at: &str,
        source: &str,
    ) -> Result<()> {
        for (id, old, new) in changes {
            db.execute(
                "INSERT INTO category_audit (memory_id, old_category, new_category, changed_at, source)
                 VALUES (?, ?, ?, ?, ?)",
                params![id, old, new, changed_at, source],
            )?;
        }
        Ok(())
    }

    fn remember_category_changes(
        &self,
        changes: &[(String, String, String)],
        changed_at: &str,
        source: &str,
    ) {
        if changes.is_empty() {
            return;
        }
        let mut ring = self.category_changes.lock().unwrap();
        for (id, old, new) in changes.iter().rev() {
            ring.push_front(CategoryChange {
                memory_id: id.clone(),
                old_category: old.clone(),
                new_category: new.clone(),
                changed_at: changed_at.to_string(),
                source: source.to_string(),
            });
        }
        while ring.len() > CATEGORY_CHANGE_RING {
            ring.pop_back();
        }
    }

    // ------------------------------------------------------------------
    // 记忆 CRUD
    // ------------------------------------------------------------------

    pub fn store(&self, memory: &Memory, embedding: Option<&[f32]>) -> Result<String> {
        {
            let conn = self.conn.lock().unwrap();
            let tx = conn.unchecked_transaction()?;

            tx.execute(
                "INSERT OR IGNORE INTO namespaces (name, description, created_at) VALUES (?, '', ?)",
                params![memory.namespace, memory.created_at],
            )?;

            tx.execute(
                r#"INSERT OR REPLACE INTO memories
                   (id, namespace, content, summary, entities, topics, category,
                    importance, connections, consolidated, source, created_at, updated_at,
                    project, owner, scope)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"#,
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
                    memory.project,
                    memory.owner,
                    memory.scope,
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
        }
        self.snapshot_apply(|st| Self::upsert_in(st, memory.clone(), embedding));
        Ok(memory.id.clone())
    }

    /// 直接读库取一条（写入路径与 bench 用；读工具走 [`Self::find_in_snapshot`]）
    pub fn get(&self, id: &str) -> Result<Option<Memory>> {
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row("SELECT * FROM memories WHERE id = ?", params![id], row_to_memory)
            .optional()?)
    }

    /// 从内存快照取一条
    pub fn find_in_snapshot(&self, id: &str) -> Option<Memory> {
        let st = self.snapshot.lock().unwrap();
        st.rows
            .as_ref()?
            .iter()
            .find(|r| r.memory.id == id)
            .map(|r| r.memory.clone())
    }

    pub fn delete(&self, id: &str) -> Result<bool> {
        let deleted = {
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
            deleted
        };
        if deleted {
            self.snapshot_remove(id);
        }
        Ok(deleted)
    }

    /// 更新一条记忆。分类发生变化时记审计（`source` 写调用方，如 "update_memory via zcode"）。
    pub fn update(&self, memory_id: &str, patch: &MemoryPatch, source: &str) -> Result<Option<Memory>> {
        let now = chrono::Utc::now().to_rfc3339();
        let (updated, category_change) = {
            let conn = self.conn.lock().unwrap();
            let before = conn
                .query_row("SELECT * FROM memories WHERE id = ?", params![memory_id], row_to_memory)
                .optional()?;
            let Some(before) = before else {
                return Ok(None);
            };

            let tx = conn.unchecked_transaction()?;
            let (set_sql, set_vals) = patch.sql();
            // 一个字段都没改也照常刷新 updated_at
            let set_clause = if set_sql.is_empty() {
                "updated_at = ?".to_string()
            } else {
                format!("{set_sql}, updated_at = ?")
            };
            let mut stmt = tx.prepare(&format!("UPDATE memories SET {set_clause} WHERE id = ?"))?;
            let mut param_refs: Vec<&dyn rusqlite::ToSql> =
                set_vals.iter().map(|b| b.as_ref()).collect();
            param_refs.push(&now);
            param_refs.push(&memory_id);
            stmt.execute(param_refs.as_slice())?;
            drop(stmt);

            if let Some(emb) = &patch.new_embedding {
                tx.execute(
                    "INSERT OR REPLACE INTO memory_vectors (id, embedding) VALUES (?, ?)",
                    params![memory_id, f32_vec_to_bytes(emb)],
                )?;
            }
            let category_change = match &patch.category {
                Some(new_cat) if *new_cat != before.category => {
                    let change = (memory_id.to_string(), before.category.clone(), new_cat.clone());
                    Self::audit_category_changes(&tx, &[change.clone()], &now, source)?;
                    Some(change)
                }
                _ => None,
            };

            let updated = tx
                .query_row("SELECT * FROM memories WHERE id = ?", params![memory_id], row_to_memory)
                .optional()?;
            tx.commit()?;
            (updated, category_change)
        };

        match updated {
            Some(m) => {
                self.snapshot_apply(|st| Self::upsert_in(st, m.clone(), patch.new_embedding.as_deref()));
                if let Some(change) = category_change {
                    self.remember_category_changes(&[change], &now, source);
                }
                Ok(Some(m))
            }
            None => Ok(None),
        }
    }

    /// 批量修改一组记忆的分类 / 归属。一次事务完成，分类变化记审计。
    pub fn bulk_update(&self, ids: &[String], patch: &BulkPatch, source: &str) -> Result<BulkOutcome> {
        let mut outcome = BulkOutcome::default();
        if ids.is_empty() || patch.is_empty() {
            return Ok(outcome);
        }

        let now = chrono::Utc::now().to_rfc3339();
        let mut changes: Vec<(String, String, String)> = Vec::new();
        let refreshed = {
            let conn = self.conn.lock().unwrap();
            let before = fetch_memories_by_id(&conn, ids)?;
            let existing: HashSet<&str> = before.iter().map(|m| m.id.as_str()).collect();
            outcome.missing = ids.iter().filter(|id| !existing.contains(id.as_str())).cloned().collect();
            outcome.matched = before.len();

            let tx = conn.unchecked_transaction()?;
            let (set_sql, set_vals) = patch.sql();
            let sql = format!("UPDATE memories SET {set_sql}, updated_at = ? WHERE id = ?");
            let mut stmt = tx.prepare(&sql)?;
            for m in &before {
                let mut param_refs: Vec<&dyn rusqlite::ToSql> =
                    set_vals.iter().map(|b| b.as_ref()).collect();
                param_refs.push(&now);
                param_refs.push(&m.id);
                if stmt.execute(param_refs.as_slice())? > 0 {
                    outcome.updated += 1;
                }
                if let Some(new_cat) = &patch.category {
                    if *new_cat != m.category {
                        changes.push((m.id.clone(), m.category.clone(), new_cat.clone()));
                    }
                }
            }
            drop(stmt);
            Self::audit_category_changes(&tx, &changes, &now, source)?;
            outcome.category_changed = changes.len();
            tx.commit()?;

            // 回读受影响的行（同样的页刚写过，基本都在缓存里）
            fetch_memories_by_id(&conn, ids)?
        };
        // 先放开主连接再动快照：任何地方都不许同时持有这两把锁去等对方
        self.snapshot_apply(|st| {
            for m in refreshed {
                Self::upsert_in(st, m, None);
            }
        });
        self.remember_category_changes(&changes, &now, source);
        Ok(outcome)
    }

    /// 本进程最近做过的分类变更，新的在前
    pub fn recent_category_changes(&self, limit: usize) -> Vec<CategoryChange> {
        let ring = self.category_changes.lock().unwrap();
        ring.iter().take(limit).cloned().collect()
    }

    /// category_audit 表里的总条数（排查与测试用；读库，不进请求路径）
    pub fn count_category_audit(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.query_row("SELECT COUNT(*) FROM category_audit", [], |r| r.get(0))?)
    }

    /// 列表查询，直接读库（bench 与启动期批处理用；读工具走 [`Self::list_in`]）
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
    // 快照：加载、重载、探测
    // ------------------------------------------------------------------

    /// 后台探测：快照是否需要重载。
    /// 用主连接的 PRAGMA data_version 探测外部进程直写（本进程的写入经同一连接提交，不改变该值）。
    /// **会占主连接**——主连接上的一条慢 SQL 能让这里等几十秒，所以只准在后台线程跑，
    /// 绝不能进请求路径（2026-12-22 就是因为它在请求路径上，检索被 stats 的慢查询堵了 47 秒）。
    fn peek_snapshot(&self) -> Result<bool> {
        let version = self.data_version()?;
        let st = self.snapshot.lock().unwrap();
        let changed = match (&st.rows, st.data_version) {
            (Some(_), Some(v)) => v != version,
            _ => true,
        };
        let due = st.retry_at.map_or(true, |t| Instant::now() >= t);
        Ok((changed || st.reload_needed) && !st.loading && due)
    }

    fn data_version(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.pragma_query_value(None, "data_version", |r| r.get(0))?)
    }

    /// 后台巡检用：需要重载就触发一次
    pub fn reload_if_needed(self: &Arc<Self>) {
        if matches!(self.peek_snapshot(), Ok(true)) {
            self.spawn_reload();
        }
    }

    /// 启动后台巡检：每隔 `period` 探测一次外部直写。探测在阻塞线程上做，不占请求路径。
    pub fn start_snapshot_watcher(self: &Arc<Self>, period: Duration) {
        let storage = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let probe = Arc::clone(&storage);
                let _ = tokio::task::spawn_blocking(move || probe.reload_if_needed()).await;
            }
        });
    }

    /// 读工具取快照：**只碰内存**。已有快照立即返回（外部直写由后台巡检负责发现）；
    /// 尚无快照（刚启动）时触发首次加载并等待它完成。
    pub async fn ensure_snapshot(self: &Arc<Self>) -> Result<SnapshotView> {
        let mut epoch = self.snapshot_epoch.subscribe();
        let deadline = Instant::now() + SNAPSHOT_WAIT_LIMIT;
        loop {
            {
                let mut st = self.snapshot.lock().unwrap();
                if let Some(rows) = &st.rows {
                    return Ok(SnapshotView {
                        rows: rows.clone(),
                        namespaces: st.namespaces.clone(),
                        meta: st.meta.clone(),
                    });
                }
                // 首次加载失败后会退避一会儿；退避期间不重复触发
                if !st.loading && st.retry_at.map_or(true, |t| Instant::now() >= t) {
                    st.loading = true;
                    drop(st);
                    self.run_reload();
                }
            }
            if Instant::now() >= deadline {
                return Err(anyhow!("内存快照尚未就绪（数据库读取过慢），请稍后重试"));
            }
            // 等状态推进；超时兜底轮询，加载失败重试时也不会错过
            let _ = tokio::time::timeout(Duration::from_millis(500), epoch.changed()).await;
        }
    }

    /// 启动后预热：后台把快照读进内存，首个读请求不必等
    pub fn warm_snapshot(self: &Arc<Self>) {
        if matches!(self.peek_snapshot(), Ok(true)) {
            self.spawn_reload();
        }
    }

    /// 后台单飞重载（要求当前没有重载在进行）
    fn spawn_reload(self: &Arc<Self>) {
        {
            let mut st = self.snapshot.lock().unwrap();
            if st.loading {
                return;
            }
            st.loading = true;
        }
        self.run_reload();
    }

    /// 起一个后台任务做重载；调用方须已把 loading 置为 true
    fn run_reload(self: &Arc<Self>) {
        let worker = Arc::clone(self);
        let watcher = Arc::clone(self);
        tokio::spawn(async move {
            let started = Instant::now();
            let result = tokio::task::spawn_blocking(move || worker.reload_blocking()).await;
            match result {
                Ok(Ok(n)) => tracing::info!(
                    target: "storage",
                    rows = n,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "内存快照已加载"
                ),
                Ok(Err(e)) => tracing::warn!(target: "storage", error = %e, elapsed_ms = started.elapsed().as_millis() as u64, "内存快照加载失败"),
                Err(e) => {
                    // 任务 panic 时 reload_blocking 没机会收尾；不复位的话 loading 永远为 true，再也不重载
                    watcher.reload_aborted();
                    tracing::error!(target: "storage", error = %e, "内存快照加载任务异常退出");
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
                    tracing::debug!(target: "storage", attempt, "内存快照加载期间有写入，重读");
                }
                Err(ReloadError::Other(e)) => {
                    last_err = Some(e);
                    break;
                }
            }
        }
        self.reload_aborted();
        self.snapshot_epoch.send_modify(|e| *e += 1);
        Err(last_err.unwrap_or_else(|| anyhow!("内存快照加载期间数据持续变化，已安排重试")))
    }

    /// 一轮加载：记下版本号 → 只读连接读全量 → 复核窗口内没有变化才换入
    fn reload_once(&self) -> Result<usize, ReloadError> {
        let version_before = self.data_version().map_err(ReloadError::Other)?;
        let gen_before = self.write_gen.load(Ordering::SeqCst);
        let loaded = {
            let conn = self.read_conn.lock().unwrap();
            load_all(&conn).map_err(ReloadError::Other)?
        };
        self.commit_reload(loaded, version_before, gen_before)
    }

    /// 换入快照前的复核。外部直写（版本变了）或本进程写入（代数变了）发生在读取窗口内时，
    /// 新读到的数据未必包含它，而它的增量已经打在旧快照上——换入会把它弄丢，所以这一轮作废。
    fn commit_reload(
        &self,
        loaded: Loaded,
        version_before: i64,
        gen_before: u64,
    ) -> Result<usize, ReloadError> {
        // 复核版本号要占主连接，可能排在一条慢 SQL 后面。
        // 必须在拿快照锁**之前**做：拿着快照锁等主连接，等于让所有读请求陪它一起等。
        let version_after = self.data_version().map_err(ReloadError::Other)?;
        let mut st = self.snapshot.lock().unwrap();
        if version_after != version_before || self.write_gen.load(Ordering::SeqCst) != gen_before {
            return Err(ReloadError::Stale);
        }
        let n = loaded.rows.len();
        st.rows = Some(Arc::new(loaded.rows));
        st.namespaces = loaded.namespaces;
        st.meta = loaded.meta;
        st.data_version = Some(version_after);
        st.loaded_at = Some(Instant::now());
        st.reload_needed = false;
        st.loading = false;
        st.retry_at = None;
        Ok(n)
    }

    /// 同步版取快照（测试与 bench 用；读请求走 [`Self::ensure_snapshot`]）
    fn ensure_snapshot_blocking(&self) -> Result<Arc<Vec<SnapRow>>> {
        if self.peek_snapshot()? {
            self.reload_blocking()?;
        }
        self.snapshot
            .lock()
            .unwrap()
            .rows
            .clone()
            .context("内存快照不可用")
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
    // 读（纯内存：输入是快照行，不碰 SQLite）
    // ------------------------------------------------------------------

    /// 余弦相似度 top-k；只给有向量的行打分，先过滤再打分。
    pub fn search_in(
        rows: &[SnapRow],
        query_embedding: &[f32],
        filter: &MemFilter<'_>,
        top_k: usize,
    ) -> Vec<MemorySearchResult> {
        let mut scored: Vec<(f64, &SnapRow)> = rows
            .iter()
            .filter(|r| !r.emb.is_empty())
            .filter(|r| filter.matches(&r.memory))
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
        filter: &MemFilter<'_>,
        limit: usize,
    ) -> Vec<TextHit> {
        let needle_lower = needle.to_lowercase();
        if needle_lower.is_empty() {
            return vec![];
        }
        let mut hits: Vec<TextHit> = rows
            .iter()
            .filter(|r| filter.matches(&r.memory))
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

    /// 列表：按创建时间倒序，返回 (符合条件的总数, 当前页)
    pub fn list_in(
        rows: &[SnapRow],
        filter: &MemFilter<'_>,
        offset: usize,
        limit: usize,
    ) -> (usize, Vec<Memory>) {
        let mut matched: Vec<&SnapRow> =
            rows.iter().filter(|r| filter.matches(&r.memory)).collect();
        let total = matched.len();
        matched.sort_by(|a, b| {
            b.memory
                .created_at
                .cmp(&a.memory.created_at)
                .then_with(|| b.memory.id.cmp(&a.memory.id))
        });
        let page = matched
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|r| r.memory.clone())
            .collect();
        (total, page)
    }

    /// 统计
    pub fn stats_in(rows: &[SnapRow], filter: &MemFilter<'_>) -> SnapshotStats {
        let mut stats = SnapshotStats::default();
        for r in rows.iter().filter(|r| filter.matches(&r.memory)) {
            let m = &r.memory;
            stats.total += 1;
            *stats.by_category.entry(m.category.clone()).or_insert(0) += 1;
            *stats.by_namespace.entry(m.namespace.clone()).or_insert(0) += 1;
            if !m.consolidated {
                stats.unconsolidated += 1;
            }
            if !r.emb.is_empty() {
                stats.vector_count += 1;
            }
            if m.has_ownership() {
                stats.with_ownership += 1;
            }
        }
        stats
    }

    /// 同步版语义检索（测试与 bench 用；读请求走 ensure_snapshot + search_in）
    pub fn search(
        &self,
        query_embedding: &[f32],
        namespace: Option<&str>,
        top_k: usize,
        category: Option<&str>,
    ) -> Result<Vec<MemorySearchResult>> {
        let rows = self.ensure_snapshot_blocking()?;
        let categories = category.map(|c| vec![c.to_string()]);
        let filter = MemFilter { namespace, categories: categories.as_deref(), ..Default::default() };
        Ok(Self::search_in(&rows, query_embedding, &filter, top_k))
    }

    /// 同步版字面检索（测试用；读请求走 ensure_snapshot + search_text_in）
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
        let categories = category.map(|c| vec![c.to_string()]);
        let filter = MemFilter { namespace, categories: categories.as_deref(), ..Default::default() };
        Ok(Self::search_text_in(&rows, needle, &filter, limit))
    }

    // ------------------------------------------------------------------
    // WAL 维护
    // ------------------------------------------------------------------

    /// 周期性 checkpoint：PASSIVE 不阻塞读写，在独立连接上执行。
    /// 只能用 PASSIVE——TRUNCATE / RESTART 会重置 WAL 头，主连接看到的 data_version 跟着变，
    /// 会被当成外部直写而触发重载（有单测钉住）。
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
    // 统计（直接读库；读工具走 [`Self::stats_in`]）
    // ------------------------------------------------------------------

    pub fn get_stats(&self, namespace: Option<&str>) -> Result<MemoryStats> {
        let conn = self.conn.lock().unwrap();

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

        let mut by_namespace = HashMap::new();
        {
            let sql = "SELECT namespace, COUNT(*) FROM memories GROUP BY namespace";
            let mut stmt = conn.prepare(sql)?;
            let rows: Vec<(String, i64)> = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                .collect::<Result<Vec<_>, _>>()?;
            for (k, v) in rows {
                by_namespace.insert(k, v);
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
            by_namespace,
        })
    }

    /// 已登记的命名空间，直接读库（bench 用；读请求用快照里的 `SnapshotView::namespaces`）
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

    /// 向量条数，直接读库（读请求用快照里的 `SnapshotStats::vector_count`）
    pub fn count_vectors(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.query_row("SELECT COUNT(*) FROM memory_vectors", [], |r| r.get(0))?)
    }

    /// 更新或插入一条记忆的向量嵌入
    pub fn update_embedding(&self, id: &str, embedding: &[f32]) -> Result<()> {
        {
            let conn = self.conn.lock().unwrap();
            let blob = f32_vec_to_bytes(embedding);
            conn.execute(
                "INSERT OR REPLACE INTO memory_vectors (id, embedding) VALUES (?, ?)",
                params![id, blob],
            )?;
        }
        self.snapshot_apply(|st| {
            if let Some(rows) = &mut st.rows {
                let rows = Arc::make_mut(rows);
                if let Some(r) = rows.iter_mut().find(|r| r.memory.id == id) {
                    r.emb = embedding.to_vec();
                }
            }
        });
        Ok(())
    }

    // ------------------------------------------------------------------
    // 元数据（向量空间标识等）
    // ------------------------------------------------------------------

    /// 读 kv_meta：快照里有就直接用，没有（尚未加载）才读库
    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        if let Some(v) = self.snapshot.lock().unwrap().meta.get(key) {
            return Ok(Some(v.clone()));
        }
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row("SELECT value FROM kv_meta WHERE key = ?", params![key], |r| r.get(0))
            .optional()?)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        {
            let conn = self.conn.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO kv_meta (key, value) VALUES (?, ?)",
                params![key, value],
            )?;
        }
        if let Ok(mut st) = self.snapshot.lock() {
            if st.rows.is_some() {
                st.meta.insert(key.to_string(), value.to_string());
            }
        }
        Ok(())
    }
}

// ------------------------------------------------------------------
// 辅助函数
// ------------------------------------------------------------------

/// 按 id 取记忆（分批 IN），只返回库里存在的
fn fetch_memories_by_id(conn: &Connection, ids: &[String]) -> Result<Vec<Memory>> {
    let mut out = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(ID_CHUNK) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let sql = format!("SELECT * FROM memories WHERE id IN ({placeholders})");
        let mut stmt = conn.prepare(&sql)?;
        let param_refs: Vec<&dyn rusqlite::ToSql> =
            chunk.iter().map(|s| s as &dyn rusqlite::ToSql).collect();
        let rows = stmt.query_map(param_refs.as_slice(), row_to_memory)?;
        for row in rows {
            out.push(row?);
        }
    }
    Ok(out)
}

/// 一次性读出快照需要的全部内容。放在同一个读事务里，保证三者来自同一个数据库状态。
fn load_all(conn: &Connection) -> Result<Loaded> {
    let tx = conn.unchecked_transaction()?;

    let mut stmt = tx.prepare(
        "SELECT m.id, m.namespace, m.content, m.summary, m.entities, m.topics, \
         m.category, m.importance, m.connections, m.consolidated, m.source, \
         m.created_at, m.updated_at, m.project, m.owner, m.scope, v.embedding \
         FROM memories m LEFT JOIN memory_vectors v ON v.id = m.id",
    )?;
    let rows = stmt.query_map([], |row| {
        let memory = row_to_memory(row)?;
        // 按列名取：按序号取过一次错的（加归属列后序号后移，向量读成了 scope 列，
        // 整个快照的向量都成了空——语义检索一条都搜不出来）
        let blob: Option<Vec<u8>> = row.get("embedding")?;
        Ok(SnapRow::new(
            memory,
            blob.map(|b| bytes_to_f32_vec(&b)).unwrap_or_default(),
        ))
    })?;
    let rows = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);

    let namespaces = {
        let mut stmt = tx.prepare("SELECT name FROM namespaces ORDER BY name")?;
        let rows = stmt.query_map([], |r| r.get(0))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let meta = {
        let mut stmt = tx.prepare("SELECT key, value FROM kv_meta")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        rows.collect::<Result<HashMap<_, _>, _>>()?
    };

    tx.commit()?;
    Ok(Loaded { rows, namespaces, meta })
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
        project: row.get("project")?,
        owner: row.get("owner")?,
        scope: row.get("scope")?,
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

    fn load_sync(storage: &SQLiteStorage) -> Arc<Vec<SnapRow>> {
        storage.ensure_snapshot_blocking().unwrap()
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
        assert!(storage.find_in_snapshot(&a.id).is_none());
        assert_eq!(storage.find_in_snapshot(&b.id).map(|m| m.id), Some(b.id));
        cleanup(&path);
    }

    #[test]
    fn update_replaces_content_and_keeps_embedding_when_not_reembedded() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 旧内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = load_sync(&storage);

        let new_emb = emb_of("alpha 新内容 gamma");
        storage
            .update(
                &a.id,
                &MemoryPatch {
                    content: Some("alpha 新内容 gamma".to_string()),
                    new_embedding: Some(new_emb.clone()),
                    ..Default::default()
                },
                "test",
            )
            .unwrap()
            .unwrap();
        assert!(storage.search_text("旧内容", None, None, 10).unwrap().is_empty());
        assert_eq!(storage.search_text("gamma", None, None, 10).unwrap().len(), 1);

        // 只改重要度：正文和向量都保留
        storage
            .update(&a.id, &MemoryPatch { importance: Some(0.9), ..Default::default() }, "test")
            .unwrap()
            .unwrap();
        let hits = storage.search(&new_emb, None, 10, None).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, a.id);
        assert!((hits[0].similarity - 1.0).abs() < 1e-6, "向量未被重嵌时应原样保留");
        assert_eq!(hits[0].memory.importance, 0.9);

        // 不存在的 id
        assert!(storage
            .update("no-such-id", &MemoryPatch { importance: Some(1.0), ..Default::default() }, "test")
            .unwrap()
            .is_none());
        cleanup(&path);
    }

    #[test]
    fn own_writes_do_not_reload_but_external_writes_do() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        assert_eq!(load_sync(&storage).len(), 1);

        // 本进程写入：增量维护，不应触发重载
        let b = new_memory("beta 内容", "ops");
        storage.store(&b, Some(&emb_of(&b.content))).unwrap();
        assert!(!storage.peek_snapshot().unwrap(), "本进程写入不应触发重载");
        assert_eq!(load_sync(&storage).len(), 2);

        // 外部进程直写（如 sync_local_to_104.py）：应被探测到并重载
        let ext = Connection::open(&path).unwrap();
        ext.execute(
            "INSERT INTO memories (id, namespace, content, created_at, updated_at) \
             VALUES ('ext-1', 'ops', '外部直入', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        assert!(storage.peek_snapshot().unwrap(), "外部直写应触发重载");
        assert_eq!(load_sync(&storage).len(), 3);
        assert!(!storage.peek_snapshot().unwrap(), "重载后回到平稳态");

        // 外部删除同样可见
        ext.execute("DELETE FROM memories WHERE id = 'ext-1'", []).unwrap();
        assert_eq!(load_sync(&storage).len(), 2);
        drop(ext);
        cleanup(&path);
    }

    #[test]
    fn periodic_checkpoints_do_not_look_like_external_writes() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = load_sync(&storage);
        let need_reload = || storage.peek_snapshot().unwrap();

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
        assert_eq!(load_sync(&storage).len(), 3);

        // 退出前的 TRUNCATE checkpoint 会重置 WAL 头，主连接看到的 data_version 随之变化。
        // 它只在进程退出后执行，不影响运行期——所以周期性 checkpoint 必须用 PASSIVE，
        // 改成周期性 TRUNCATE 的话快照会每轮重载一次（这条断言会先失败）。
        storage.checkpoint_truncate().unwrap();
        assert!(need_reload(), "TRUNCATE checkpoint 会改变 data_version");
        assert_eq!(load_sync(&storage).len(), 3);
        cleanup(&path);
    }

    #[test]
    fn write_during_reload_window_is_not_lost() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = load_sync(&storage);

        // 模拟重载窗口内的一次写入：按窗口起点取版本/代数 → 写入（增量打到旧快照）→
        // 用「不含这笔写入」的数据换入
        let version = storage.data_version().unwrap();
        let gen = storage.write_gen.load(Ordering::SeqCst);
        let b = new_memory("窗口内写入", "ops");
        storage.store(&b, Some(&emb_of(&b.content))).unwrap();
        let stale = Loaded {
            rows: vec![SnapRow::new(a.clone(), emb_of(&a.content))],
            namespaces: vec!["ops".to_string()],
            meta: HashMap::new(),
        };
        assert!(matches!(
            storage.commit_reload(stale, version, gen),
            Err(ReloadError::Stale)
        ));
        // 旧快照仍带着这笔写入
        assert_eq!(storage.search_text("窗口内写入", None, None, 10).unwrap().len(), 1);

        // 版本/代数对得上时才换入
        let version = storage.data_version().unwrap();
        let gen = storage.write_gen.load(Ordering::SeqCst);
        let fresh = Loaded {
            rows: (*load_sync(&storage)).clone(),
            namespaces: vec!["ops".to_string()],
            meta: HashMap::new(),
        };
        assert_eq!(storage.commit_reload(fresh, version, gen).unwrap(), 2);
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

        // 多个并发读请求在尚无快照时等待同一次后台加载
        let (r1, r2, r3) = tokio::join!(
            storage.ensure_snapshot(),
            storage.ensure_snapshot(),
            storage.ensure_snapshot()
        );
        for view in [r1.unwrap(), r2.unwrap(), r3.unwrap()] {
            assert_eq!(view.rows.len(), 1);
            assert_eq!(view.namespaces, vec!["ops".to_string()]);
        }
        let status = storage.snapshot_status();
        assert!(status.loaded);
        assert!(!status.reloading);
        drop(storage);
        cleanup(&path);
    }

    /// 2026-12-22 的事故形态：主连接被一条慢 SQL 占住时，读请求不能跟着等。
    #[tokio::test]
    async fn reads_do_not_wait_for_the_main_connection() {
        let path = temp_db();
        let storage = Arc::new(SQLiteStorage::open(&path, 8).unwrap());
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = storage.ensure_snapshot().await.unwrap();

        // 把主连接锁死，模拟一条跑几十秒的 SQL
        let held = storage.conn.lock().unwrap();
        let view = tokio::time::timeout(Duration::from_millis(500), storage.ensure_snapshot())
            .await
            .expect("读请求被主连接堵住了")
            .unwrap();
        assert_eq!(view.rows.len(), 1);
        assert_eq!(storage.find_in_snapshot(&a.id).map(|m| m.id), Some(a.id));
        drop(held);
        drop(storage);
        cleanup(&path);
    }

    /// 后台重载复核版本号时要占主连接：不许拿着快照锁去等，否则读请求全被堵住。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reload_never_holds_snapshot_lock_while_waiting_for_main_connection() {
        let path = temp_db();
        let storage = Arc::new(SQLiteStorage::open(&path, 8).unwrap());
        let a = new_memory("alpha 内容", "ops");
        storage.store(&a, Some(&emb_of(&a.content))).unwrap();
        let _ = storage.ensure_snapshot().await.unwrap();

        // 主连接锁不是 Send，不能跨 await 持有：交给一个独立线程占着
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = {
            let held_storage = Arc::clone(&storage);
            std::thread::spawn(move || {
                let _held = held_storage.conn.lock().unwrap();
                let _ = release_rx.recv();
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        storage.spawn_reload(); // 会在复核版本号处卡在主连接上
        tokio::time::sleep(Duration::from_millis(100)).await;
        for _ in 0..5 {
            let view = tokio::time::timeout(Duration::from_millis(500), storage.ensure_snapshot())
                .await
                .expect("重载拿着快照锁等主连接，读请求被堵住了")
                .unwrap();
            assert_eq!(view.rows.len(), 1, "重载期间照常用旧快照");
        }
        let _ = release_tx.send(());
        holder.join().unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(storage);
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

        let sql_all = storage.get_stats(None).unwrap();
        let sql_ops = storage.get_stats(Some("ops")).unwrap();
        let rows = load_sync(&storage);
        let mem_all = SQLiteStorage::stats_in(&rows, &MemFilter::default());
        let mem_ops = SQLiteStorage::stats_in(
            &rows,
            &MemFilter { namespace: Some("ops"), ..Default::default() },
        );
        for (x, y) in [(&sql_all, &mem_all), (&sql_ops, &mem_ops)] {
            assert_eq!(x.total_memories, y.total);
            assert_eq!(x.by_category, y.by_category);
            assert_eq!(x.unconsolidated_count, y.unconsolidated);
        }
        assert_eq!(sql_all.by_namespace, mem_all.by_namespace);
        assert_eq!(mem_all.vector_count, 3);
        assert_eq!(mem_ops.total, 2);
        assert_eq!(mem_ops.unconsolidated, 1);

        // 写入/删除后计数跟着变
        storage.delete(&a.id).unwrap();
        let rows = load_sync(&storage);
        assert_eq!(SQLiteStorage::stats_in(&rows, &MemFilter::default()).total, 2);
        cleanup(&path);
    }

    #[test]
    fn migration_adds_ownership_columns_to_old_db() {
        let path = temp_db();
        {
            // 2026-12 之前的表结构：没有 project / owner / scope，也没有 category_audit
            let old = Connection::open(&path).unwrap();
            old.execute_batch(
                "CREATE TABLE memories (
                    id TEXT PRIMARY KEY, namespace TEXT NOT NULL DEFAULT 'default',
                    content TEXT NOT NULL, summary TEXT, entities TEXT DEFAULT '[]',
                    topics TEXT DEFAULT '[]', category TEXT DEFAULT 'fact',
                    importance REAL DEFAULT 0.5, connections TEXT DEFAULT '[]',
                    consolidated INTEGER DEFAULT 0, source TEXT DEFAULT 'mcp',
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                 INSERT INTO memories (id, namespace, content, category, created_at, updated_at)
                 VALUES ('old-1', 'default', '老数据', 'fact', '2026-01-01T00:00:00+00:00',
                         '2026-01-01T00:00:00+00:00');",
            )
            .unwrap();
        }

        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let old = storage.get("old-1").unwrap().unwrap();
        assert_eq!(old.content, "老数据");
        assert_eq!((old.project, old.owner, old.scope), (None, None, None));
        assert!(storage.find_in_snapshot("old-1").is_none(), "尚未加载快照");

        // 老数据进快照后也能读到；新写入带归属字段
        let rows = load_sync(&storage);
        assert_eq!(rows.len(), 1);
        let mut m = new_memory("带归属的新数据", "default");
        m.project = Some("appoint".to_string());
        m.owner = Some("信息中心".to_string());
        m.scope = Some("挂号".to_string());
        storage.store(&m, Some(&emb_of(&m.content))).unwrap();
        let got = storage.get(&m.id).unwrap().unwrap();
        assert_eq!(got.project.as_deref(), Some("appoint"));
        assert_eq!(got.owner.as_deref(), Some("信息中心"));
        assert_eq!(got.scope.as_deref(), Some("挂号"));

        // 重复 open 不会重复加列
        drop(storage);
        let again = SQLiteStorage::open(&path, 8).unwrap();
        assert_eq!(again.get(&m.id).unwrap().unwrap().project.as_deref(), Some("appoint"));
        drop(again);
        cleanup(&path);
    }

    #[test]
    fn filter_matches_namespace_category_ownership_tag_and_time() {
        let mut m = new_memory("内容", "ns-a");
        m.category = "todo".to_string();
        m.project = Some("Appoint".to_string());
        m.topics = vec!["NAT".to_string(), "审计".to_string()];
        m.created_at = "2026-12-10T08:00:00.000000000+00:00".to_string();
        m.updated_at = "2026-12-20T08:00:00.000000000+00:00".to_string();
        m.importance = 0.8;

        let cats = vec!["todo".to_string(), "ops".to_string()];
        let all = MemFilter {
            namespace: Some("ns-a"),
            categories: Some(&cats),
            project: Some("appoint"),
            tag: Some("nat"),
            min_importance: Some(0.8),
            created_after: Some("2026-12-01"),
            created_before: Some("2026-12-10"), // 只到日：含当天
            updated_after: Some("2026-12-15T00:00:00+00:00"),
            ..Default::default()
        };
        assert!(all.matches(&m), "全部条件都满足");

        let fails = |f: MemFilter<'_>| !f.matches(&m);
        assert!(fails(MemFilter { namespace: Some("ns-b"), ..Default::default() }));
        assert!(fails(MemFilter { categories: Some(&cats[1..]), ..Default::default() }));
        assert!(fails(MemFilter { project: Some("his"), ..Default::default() }));
        assert!(fails(MemFilter { owner: Some("某人"), ..Default::default() }));
        assert!(fails(MemFilter { tag: Some("审计科"), ..Default::default() }), "标签整串相等，不做子串");
        assert!(fails(MemFilter { min_importance: Some(0.9), ..Default::default() }));
        assert!(fails(MemFilter { created_after: Some("2026-12-11"), ..Default::default() }));
        assert!(fails(MemFilter { updated_before: Some("2026-12-19"), ..Default::default() }));
        // 各条件单独给也都能命中
        for single in [
            MemFilter { namespace: Some("ns-a"), ..Default::default() },
            MemFilter { categories: Some(&cats[..1]), ..Default::default() },
            MemFilter { project: Some("APPOINT"), ..Default::default() },
            MemFilter { tag: Some("审计"), ..Default::default() },
        ] {
            assert!(single.matches(&m));
        }
        // 没填归属的记忆：归属条件是「等于某值」时命中不了，不限（None）时能
        let bare = new_memory("没有归属", "ns-a");
        assert!(!MemFilter { project: Some("appoint"), ..Default::default() }.matches(&bare));
        assert!(MemFilter::default().matches(&bare));

        // 时间界：只写到日的上界含当天；完整时间戳 Z 与 +00:00 两种写法都认，两端都含
        assert!(MemFilter { created_before: Some("2026-12-10"), ..Default::default() }.matches(&m));
        assert!(!MemFilter { created_before: Some("2026-12-09"), ..Default::default() }.matches(&m));
        assert!(MemFilter { updated_before: Some("2026-12-20T08:00:00Z"), ..Default::default() }.matches(&m));
        assert!(!MemFilter { updated_before: Some("2026-12-20T07:59:59+00:00"), ..Default::default() }.matches(&m));
        // 库里的时间戳是 +00:00 写法：同一时刻的下界写成 Z，按字符串比较会判成「不满足」
        assert!(MemFilter { updated_after: Some("2026-12-20T08:00:00Z"), ..Default::default() }.matches(&m));
        // 认不出的写法退回字符串比较
        assert!(MemFilter { created_after: Some("2026-12"), ..Default::default() }.matches(&m));
        assert!(!MemFilter { created_after: Some("2027"), ..Default::default() }.matches(&m));
    }

    #[test]
    fn list_in_sorts_newest_first_and_paginates() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let mut ids_by_age = Vec::new();
        for (i, (ns, cat)) in [("a", "todo"), ("b", "change"), ("a", "todo"), ("b", "todo")]
            .into_iter()
            .enumerate()
        {
            let mut m = new_memory(&format!("内容 {i}"), ns);
            m.category = cat.to_string();
            m.created_at = format!("2026-12-{:02}T00:00:00.000000000+00:00", 10 + i);
            storage.store(&m, Some(&emb_of(&m.content))).unwrap();
            ids_by_age.push(m.id);
        }
        let rows = load_sync(&storage);

        let (total, page) = SQLiteStorage::list_in(&rows, &MemFilter::default(), 0, 2);
        assert_eq!(total, 4, "不带命名空间 = 全部命名空间");
        assert_eq!(page[0].id, ids_by_age[3], "最新的在前");
        assert_eq!(page.len(), 2);
        let (_, page) = SQLiteStorage::list_in(&rows, &MemFilter::default(), 2, 2);
        assert_eq!(page[0].id, ids_by_age[1]);

        let cats = vec!["todo".to_string()];
        let filter = MemFilter { namespace: Some("b"), categories: Some(&cats), ..Default::default() };
        let (total, page) = SQLiteStorage::list_in(&rows, &filter, 0, 50);
        assert_eq!((total, page.len()), (1, 1), "total 是筛选后的数量，不是命名空间总数");
        assert_eq!(page[0].id, ids_by_age[3], "ns-b 里只有最后一条是 todo");
        cleanup(&path);
    }

    #[test]
    fn bulk_update_changes_category_records_audit_and_keeps_snapshot_in_sync() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let mut a = new_memory("a 内容", "ops");
        a.category = "fact".to_string();
        let mut b = new_memory("b 内容", "ops");
        b.category = "todo".to_string();
        b.project = Some("legacy-project".to_string());
        let c = new_memory("c 内容", "ops");
        for m in [&a, &b, &c] {
            storage.store(m, Some(&emb_of(&m.content))).unwrap();
        }
        let _ = load_sync(&storage);

        // 空补丁 / 空 id 列表：什么都不做
        assert_eq!(
            storage
                .bulk_update(&[], &BulkPatch { category: Some("todo".into()), ..Default::default() }, "t")
                .unwrap()
                .updated,
            0
        );
        assert_eq!(storage.bulk_update(&[&a.id].into_iter().cloned().collect::<Vec<_>>(), &BulkPatch::default(), "t").unwrap().updated, 0);

        let outcome = storage
            .bulk_update(
                &[a.id.clone(), b.id.clone(), "no-such-id".to_string()],
                &BulkPatch {
                    category: Some("todo".to_string()),
                    project: Some("appoint".to_string()),
                    ..Default::default()
                },
                "bulk_update_memory via test",
            )
            .unwrap();
        assert_eq!(outcome.matched, 2);
        assert_eq!(outcome.updated, 2);
        assert_eq!(outcome.category_changed, 1, "b 本来就是 todo，不算分类变更");
        assert_eq!(outcome.missing, vec!["no-such-id".to_string()]);

        // 库里和快照里都变了
        let got = storage.get(&a.id).unwrap().unwrap();
        assert_eq!((got.category.as_str(), got.project.as_deref()), ("todo", Some("appoint")));
        let snap = storage.find_in_snapshot(&a.id).unwrap();
        assert_eq!((snap.category.as_str(), snap.project.as_deref()), ("todo", Some("appoint")));
        let hits = storage.search_text("a 内容", None, Some("todo"), 10).unwrap();
        assert_eq!(hits.len(), 1, "快照里的分类已经跟着变了");
        let cats = vec!["todo".to_string()];
        let filter = MemFilter { categories: Some(&cats), ..Default::default() };
        let (total, _) = SQLiteStorage::list_in(&load_sync(&storage), &filter, 0, 10);
        assert_eq!(total, 2);

        // 审计：内存里有，表里也有
        let changes = storage.recent_category_changes(10);
        assert_eq!(changes.len(), 1);
        assert_eq!((&changes[0].memory_id, &changes[0].old_category, &changes[0].new_category),
            (&a.id, &"fact".to_string(), &"todo".to_string()));
        assert!(changes[0].source.contains("test"));
        {
            let conn = storage.conn.lock().unwrap();
            let n: i64 = conn
                .query_row("SELECT COUNT(*) FROM category_audit", [], |r| r.get(0))
                .unwrap();
            assert_eq!(n, 1);
        }

        // 归属字段传空串 = 清空
        storage
            .bulk_update(&[b.id.clone()], &BulkPatch { project: Some(String::new()), ..Default::default() }, "t")
            .unwrap();
        assert_eq!(storage.get(&b.id).unwrap().unwrap().project, None);
        assert_eq!(storage.find_in_snapshot(&b.id).unwrap().project, None);

        // 单条 update 改分类也进审计
        storage
            .update(&c.id, &MemoryPatch { category: Some("ops".to_string()), ..Default::default() }, "update_memory via test")
            .unwrap()
            .unwrap();
        let changes = storage.recent_category_changes(10);
        assert_eq!(changes.len(), 2);
        assert_eq!((&changes[0].memory_id, &changes[0].old_category), (&c.id, &"fact".to_string()));
        assert_eq!(storage.find_in_snapshot(&c.id).unwrap().category, "ops");
        cleanup(&path);
    }
}
