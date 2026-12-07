//! SQLite 存储层 — 记忆 CRUD + 向量语义检索

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::models::{Memory, MemorySearchResult, MemoryStats, Namespace, TextHit};

/// 检索快照有效期：过期后重新从 SQLite 加载，兼顾外部进程直写数据库的可见性
const SNAPSHOT_TTL: Duration = Duration::from_secs(300);

/// 全量「记忆 + 向量」快照。语义检索全在内存里算，避免每次查询都读十几 MB BLOB；
/// 102 那种整机 I/O 抖动时也不会再把检索拖成分钟级。
struct SearchSnapshot {
    loaded_at: Instant,
    rows: Vec<(Memory, Vec<f32>)>,
}

pub struct SQLiteStorage {
    conn: Mutex<Connection>,
    /// 独立连接跑 WAL checkpoint，避免周期性落盘和读请求抢同一把锁
    ckpt_conn: Mutex<Connection>,
    embedding_dim: usize,
    snapshot: Mutex<Option<SearchSnapshot>>,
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

        let storage = Self {
            conn: Mutex::new(conn),
            ckpt_conn: Mutex::new(ckpt_conn),
            embedding_dim,
            snapshot: Mutex::new(None),
        };
        storage.init_schema()?;
        Ok(storage)
    }

    /// 写入/更新/删除后作废检索快照，下次检索重新加载
    fn invalidate_snapshot(&self) {
        if let Ok(mut g) = self.snapshot.lock() {
            *g = None;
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
        self.invalidate_snapshot();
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
            self.invalidate_snapshot();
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
        self.invalidate_snapshot();

        self.get(memory_id)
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
    // 向量语义检索
    // ------------------------------------------------------------------

    pub fn search(
        &self,
        query_embedding: &[f32],
        namespace: Option<&str>,
        top_k: usize,
        category: Option<&str>,
    ) -> Result<Vec<MemorySearchResult>> {
        let mut guard = self.snapshot.lock().unwrap();
        let expired = guard
            .as_ref()
            .map(|s| s.loaded_at.elapsed() > SNAPSHOT_TTL)
            .unwrap_or(true);
        if expired {
            // 首次检索/写入后/快照过期时一次性加载；之后所有检索都命中内存
            let rows = {
                let conn = self.conn.lock().unwrap();
                load_snapshot(&conn)?
            };
            *guard = Some(SearchSnapshot {
                loaded_at: Instant::now(),
                rows,
            });
        }
        let snapshot = guard.as_ref().unwrap();

        if snapshot.rows.is_empty() {
            return Ok(vec![]);
        }

        // 计算余弦相似度（命名空间/分类过滤也在内存里做）
        let mut scored: Vec<(f64, &Memory)> = snapshot
            .rows
            .iter()
            .filter(|(mem, _)| namespace.map_or(true, |ns| mem.namespace == ns))
            .filter(|(mem, _)| category.map_or(true, |cat| mem.category == cat))
            .map(|(mem, emb)| (cosine_similarity(query_embedding, emb), mem))
            .collect();

        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(top_k);

        Ok(scored
            .into_iter()
            .map(|(sim, mem)| MemorySearchResult {
                memory: mem.clone(),
                similarity: sim,
            })
            .collect())
    }

    // ------------------------------------------------------------------
    // 字面检索（大小写不敏感子串）
    // ------------------------------------------------------------------

    /// 字面检索：IP、UUID、主机名、错误码这类精确查找，不走向量、毫秒级返回。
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
        let pattern = format!("%{}%", escape_like(needle));
        let conn = self.conn.lock().unwrap();

        let mut sql = String::from(
            "SELECT * FROM memories WHERE (content LIKE ?1 ESCAPE '\\' \
             OR ifnull(summary,'') LIKE ?1 ESCAPE '\\')",
        );
        let mut vals: Vec<Box<dyn rusqlite::ToSql>> = vec![Box::new(pattern)];
        if let Some(ns) = namespace {
            sql.push_str(" AND namespace = ?");
            vals.push(Box::new(ns.to_string()));
        }
        if let Some(cat) = category {
            sql.push_str(" AND category = ?");
            vals.push(Box::new(cat.to_string()));
        }

        let mut stmt = conn.prepare(&sql)?;
        let refs: Vec<&dyn rusqlite::ToSql> = vals.iter().map(|v| v.as_ref()).collect();
        let rows = stmt.query_map(refs.as_slice(), row_to_memory)?;

        let mut hits: Vec<TextHit> = Vec::new();
        for row in rows {
            let memory = row?;
            let (match_count, snippet) = literal_match(&memory, needle);
            if match_count > 0 {
                hits.push(TextHit { memory, match_count, snippet });
            }
        }
        hits.sort_by(|a, b| {
            b.match_count
                .cmp(&a.match_count)
                .then_with(|| b.memory.updated_at.cmp(&a.memory.updated_at))
        });
        hits.truncate(limit);
        Ok(hits)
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

    /// 库中是否已存在向量（决定 search 走向量检索还是文本回退）
    pub fn has_vectors(&self) -> Result<bool> {
        Ok(self.count_vectors()? > 0)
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
        self.invalidate_snapshot();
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

/// 一次性加载全部「记忆 + 向量」用于检索快照
fn load_snapshot(conn: &Connection) -> Result<Vec<(Memory, Vec<f32>)>> {
    let mut stmt = conn.prepare(
        "SELECT m.id, m.namespace, m.content, m.summary, m.entities, m.topics, \
         m.category, m.importance, m.connections, m.consolidated, m.source, \
         m.created_at, m.updated_at, v.embedding \
         FROM memory_vectors v JOIN memories m ON m.id = v.id",
    )?;
    let rows = stmt.query_map([], |row| {
        let memory = row_to_memory(row)?;
        let blob: Vec<u8> = row.get(13)?;
        Ok((memory, bytes_to_f32_vec(&blob)))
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

/// 转义 LIKE 通配符，配合 `ESCAPE '\'` 使用
fn escape_like(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 4);
    for c in s.chars() {
        if matches!(c, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(c);
    }
    out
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

/// 大小写不敏感命中次数
fn count_ci(haystack: &str, needle_lower: &str) -> usize {
    if needle_lower.is_empty() {
        return 0;
    }
    haystack.to_lowercase().match_indices(needle_lower).count()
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

/// 统计一条记忆的命中次数并生成 snippet（优先正文，其次摘要）
fn literal_match(memory: &Memory, needle: &str) -> (usize, String) {
    let needle_lower = needle.to_lowercase();
    let content_hits = count_ci(&memory.content, &needle_lower);
    let summary_hits = memory
        .summary
        .as_deref()
        .map(|s| count_ci(s, &needle_lower))
        .unwrap_or(0);
    let snippet = if content_hits > 0 {
        snippet_around(&memory.content, &needle_lower, 60).unwrap_or_default()
    } else {
        memory
            .summary
            .as_deref()
            .and_then(|s| snippet_around(s, &needle_lower, 60))
            .unwrap_or_default()
    };
    (content_hits + summary_hits, snippet)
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

    #[test]
    fn escape_like_escapes_wildcards() {
        assert_eq!(escape_like("100%_a\\b"), "100\\%\\_a\\\\b");
        assert_eq!(escape_like("192.168.25.11"), "192.168.25.11");
    }

    #[test]
    fn find_ci_and_snippet_keep_char_boundaries() {
        let hay = "前缀🎉192.168.25.11:80 后缀中文";
        let pos = find_ci(hay, "192.168.25.11").unwrap();
        assert_eq!(hay.chars().nth(pos), Some('1'));
        let snip = snippet_around(hay, "192.168.25.11", 2).unwrap();
        assert!(snip.contains("192.168.25.11"));
        assert!(snip.contains('🎉'));
        // 大小写不敏感
        assert_eq!(count_ci("ABC abc AbC", "abc"), 3);
    }

    #[test]
    fn search_text_finds_literal_and_filters() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = Memory::new(
            "食堂刷卡服务器 192.168.25.11:80 nginx".to_string(),
            "ops".to_string(),
            "fact".to_string(),
        );
        let b = Memory::new(
            "192.168.25.11 出现在另一条 192.168.25.11".to_string(),
            "other".to_string(),
            "fact".to_string(),
        );
        let c = Memory::new("无关记录".to_string(), "ops".to_string(), "fact".to_string());
        for m in [&a, &b, &c] {
            let emb = crate::embedding::pseudo_embedding(&m.content, 8);
            storage.store(m, Some(&emb)).unwrap();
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

        // 通配符按字面量处理，不应匹配到所有记录
        assert!(storage.search_text("%", None, None, 10).unwrap().is_empty());
        cleanup(&path);
    }

    #[test]
    fn search_snapshot_tracks_writes_and_deletes() {
        let path = temp_db();
        let storage = SQLiteStorage::open(&path, 8).unwrap();
        let a = Memory::new("alpha 内容".to_string(), "ops".to_string(), "fact".to_string());
        let emb = crate::embedding::pseudo_embedding(&a.content, 8);
        storage.store(&a, Some(&emb)).unwrap();
        let q = crate::embedding::pseudo_embedding("alpha", 8);
        assert_eq!(storage.search(&q, None, 10, None).unwrap().len(), 1);

        // 新增后快照必须失效（而不是继续返回旧结果）
        let b = Memory::new("beta 内容".to_string(), "ops".to_string(), "fact".to_string());
        let emb_b = crate::embedding::pseudo_embedding(&b.content, 8);
        storage.store(&b, Some(&emb_b)).unwrap();
        assert_eq!(storage.search(&q, None, 10, None).unwrap().len(), 2);

        // 命名空间过滤
        assert_eq!(storage.search(&q, Some("nope"), 10, None).unwrap().len(), 0);

        // 删除后快照同样要失效
        storage.delete(&a.id).unwrap();
        let hits = storage.search(&q, None, 10, None).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, b.id);
        cleanup(&path);
    }
}
