//! 数据模型定义

use chrono::Utc;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// 一条记忆单元
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Memory {
    pub id: String,
    /// 命名空间：记忆的第一层归属（项目/租户隔离），检索时可按它过滤
    pub namespace: String,
    pub content: String,
    pub summary: Option<String>,
    pub entities: Vec<String>,
    /// 标签。`store_memory` 传的 tags 就存在这里，返回时 `tags` 与 `topics` 是同一份数据
    pub topics: Vec<String>,
    /// 信息类型（标准分类之一或 uncategorized）。只表示「这是什么信息」，不表示归属
    pub category: String,
    pub importance: f64,
    pub connections: Vec<String>,
    pub consolidated: bool,
    pub source: String,
    /// 归属：属于哪个项目/系统（如 appoint、103、MediaTools）。
    /// 没填时序列化成 null 而不是省略键——读工具返回的每条记忆字段齐全，调用方不用判键存不存在
    #[serde(default)]
    pub project: Option<String>,
    /// 归属：谁负责（人/团队）
    #[serde(default)]
    pub owner: Option<String>,
    /// 归属：范围内的哪一块（模块/环境）
    #[serde(default)]
    pub scope: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl Memory {
    pub fn new(content: String, namespace: String, category: String) -> Self {
        let now = Utc::now().to_rfc3339();
        Self {
            id: Uuid::new_v4().to_string(),
            namespace,
            content,
            summary: None,
            entities: vec![],
            topics: vec![],
            category,
            importance: 0.5,
            connections: vec![],
            consolidated: false,
            source: "mcp".to_string(),
            project: None,
            owner: None,
            scope: None,
            created_at: now.clone(),
            updated_at: now,
        }
    }

    /// 归属字段里有没有非空值
    pub fn has_ownership(&self) -> bool {
        self.project.as_deref().or(self.owner.as_deref()).or(self.scope.as_deref())
            .map_or(false, |v| !v.trim().is_empty())
    }
}

/// 带相似度的记忆搜索结果
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySearchResult {
    pub memory: Memory,
    pub similarity: f64,
}

/// 字面检索命中（search_text）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextHit {
    pub memory: Memory,
    /// 命中次数（正文 + 摘要，大小写不敏感）
    pub match_count: usize,
    /// 命中位置前后各 60 字符的片段
    pub snippet: String,
}

/// 命名空间
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Namespace {
    pub name: String,
    pub description: String,
    pub created_at: String,
}

/// 记忆统计信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryStats {
    pub total_memories: i64,
    pub by_category: std::collections::HashMap<String, i64>,
    pub unconsolidated_count: i64,
    /// 已登记的命名空间（namespaces 表，可能包含已经没有记忆的）
    pub namespaces: Vec<String>,
    /// 各命名空间当前的记忆数
    pub by_namespace: std::collections::HashMap<String, i64>,
}
