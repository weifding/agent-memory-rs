//! MCP Server — 工具/资源注册与请求处理
//!
//! - 读工具（get / list / stats / search / 资源）一律只读内存快照，**请求路径上没有 SQL**
//! - 写工具的落库放到阻塞线程池，不占 tokio 工作线程
//! - category 只认标准分类（见 `categories.rs`）：写入时归一，批量修改逐条记审计
//!
//! 原因见 `storage.rs` 模块注释：宿主机内存紧张时一条冷缓存的 SQL 能跑几十秒。

use anyhow::Result;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, CacheScope, ContentBlock,
    ListResourcesResult, ListResourceTemplatesResult, ListToolsResult, PaginatedRequestParams,
    ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ResourceTemplate, ResultType, ServerCapabilities, ServerInfo, TextContent,
    Tool,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData as McpError, RoleServer, ServerHandler};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::categories;
use crate::config::AppConfig;
use crate::embedding::EmbeddingClient;
use crate::models::{Memory, MemorySearchResult};
use crate::storage::{
    BulkOutcome, BulkPatch, MemFilter, MemoryPatch, SnapshotView, SQLiteStorage,
};

#[cfg(feature = "graph")]
use crate::graph::{self, GraphDB};

/// 正文截断上限（与 Python 版 MAX_CONTENT_LENGTH 对齐）
const MAX_CONTENT_LENGTH: usize = 10_000;
/// 单次返回结果上限（与 Python 版 MAX_RESULTS 对齐）
const MAX_RESULTS: usize = 200;
/// 列表结果里正文预览的长度（字符）
const PREVIEW_CHARS: usize = 200;
/// 归属字段（project / owner / scope）的长度上限（字符）
const MAX_OWNERSHIP_LENGTH: usize = 200;
/// 审计里调用方标识的长度上限
const MAX_CALLER_LENGTH: usize = 120;
/// 批量修改一次最多点名的 memory_id 数
const MAX_BULK_IDS: usize = 2000;
/// 内存里保留多少个批量任务的状态
const JOB_KEEP: usize = 200;

/// 批量修改任务的状态。只存内存：进程重启即清，所以它不承担「最终一致」的承诺，
/// 只用来回查一次 bulk_update_memory / merge_category 的结果。
#[derive(Clone, serde::Serialize)]
pub struct Job {
    job_id: String,
    tool: String,
    /// running | done | failed
    status: String,
    /// 入队时按快照算出的命中数
    matched: usize,
    /// 分类迁移汇总，条数降序
    moves: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome: Option<BulkOutcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// 谁发起的：工具名 via 调用方
    source: String,
    created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    finished_at: Option<String>,
}

/// 批量任务表。HTTP 模式下**每个会话各有一个 MemoryHandler**，只有经 Arc 共享的东西才跨请求可见，
/// 所以任务表由 main 创建一份、传给每个 handler——放在 handler 里的话，入队和查询落在不同会话，
/// `get_job_status` 永远查不到（2026-12-22 线上验证时就是这么失败的，单测用的是同一个 handler，测不出来）。
#[derive(Default)]
pub struct JobStore {
    /// 旧的在前
    order: Vec<String>,
    map: HashMap<String, Job>,
}

pub type SharedJobs = Arc<Mutex<JobStore>>;

impl JobStore {
    pub fn insert(&mut self, job: Job) {
        while self.order.len() >= JOB_KEEP {
            let oldest = self.order.remove(0);
            self.map.remove(&oldest);
        }
        self.order.push(job.job_id.clone());
        self.map.insert(job.job_id.clone(), job);
    }

    pub fn finish(&mut self, job_id: &str, f: impl FnOnce(&mut Job)) {
        if let Some(job) = self.map.get_mut(job_id) {
            f(job);
        }
    }

    /// 最近的在前
    pub fn recent(&self, limit: usize) -> Vec<&Job> {
        self.order
            .iter()
            .rev()
            .filter_map(|id| self.map.get(id))
            .take(limit)
            .collect()
    }
}

pub struct MemoryHandler {
    pub storage: Arc<SQLiteStorage>,
    #[cfg(feature = "graph")]
    pub graph: Option<Arc<GraphDB>>,
    #[cfg(not(feature = "graph"))]
    pub graph: Option<Arc<()>>,
    pub embedding: Option<Arc<EmbeddingClient>>,
    pub config: AppConfig,
    /// 批量修改任务的状态（跨会话共享，见 [`JobStore`]）
    pub jobs: SharedJobs,
}

impl MemoryHandler {
    #[cfg(feature = "graph")]
    pub fn new(
        storage: Arc<SQLiteStorage>,
        graph: Option<Arc<GraphDB>>,
        embedding: Option<Arc<EmbeddingClient>>,
        config: AppConfig,
        jobs: SharedJobs,
    ) -> Self {
        Self {
            storage,
            graph,
            embedding,
            config,
            jobs,
        }
    }

    #[cfg(not(feature = "graph"))]
    pub fn new(
        storage: Arc<SQLiteStorage>,
        _graph: Option<Arc<()>>,
        embedding: Option<Arc<EmbeddingClient>>,
        config: AppConfig,
        jobs: SharedJobs,
    ) -> Self {
        Self {
            storage,
            graph: None,
            embedding,
            config,
            jobs,
        }
    }

    /// 生成文本嵌入：检测到 embedding 服务器时走 OpenAI 兼容接口（失败即报错，
    /// 避免伪嵌入向量混入真实向量空间），否则用字符 bigram 伪嵌入
    async fn embed_text(&self, text: &str) -> Result<Vec<f32>> {
        if let Some(c) = &self.embedding {
            let mut v = c.embed(&[text]).await?;
            return Ok(v.remove(0));
        }
        Ok(crate::embedding::pseudo_embedding(text, self.storage.embedding_dim()))
    }

    /// SQLite 写入放到阻塞线程池。宿主机 I/O 抖动时一条写能跑几十秒，不能占着
    /// tokio 工作线程——否则并发的读请求（纯内存、本来毫秒级）也排不上队。
    async fn run_write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&SQLiteStorage) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let storage = Arc::clone(&self.storage);
        tokio::task::spawn_blocking(move || f(&storage))
            .await
            .map_err(|e| anyhow::anyhow!("写入任务异常退出: {}", e))?
    }
}

impl ServerHandler for MemoryHandler {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build(),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let name = request.name.as_ref();
        let args = request.arguments.unwrap_or_default();
        let args: Value = serde_json::to_value(&args).unwrap_or(json!({}));
        // 调用方标识（客户端名 @ 工作区目录名），只用于分类变更审计。
        // `_meta` 必须从 context 里取：rmcp 反序列化时会把 params._meta 剥离到信封上，
        // 参数结构体的 meta 字段恒为 None（读它拿到的永远是 unknown——2026-12-22 线上验证踩到）
        let meta = serde_json::to_value(&context.meta).ok();
        let caller = caller_from_meta(meta.as_ref());
        tracing::info!(target: "mcp", tool = %name, arguments = %args, "tool call");

        let result = match name {
            "store_memory" => self.handle_store_memory(&args).await,
            "search_memory" => self.handle_search_memory(&args).await,
            "search_text" => self.handle_search_text(&args).await,
            "update_memory" => self.handle_update_memory(&args, &caller).await,
            "get_memory" => self.handle_get_memory(&args).await,
            "delete_memory" => self.handle_delete_memory(&args).await,
            "list_memories" => self.handle_list_memories(&args).await,
            "get_memory_stats" => self.handle_get_stats(&args).await,
            "list_categories" => self.handle_list_categories(&args).await,
            "bulk_update_memory" => self.handle_bulk_update_memory(&args, &caller).await,
            "merge_category" => self.handle_merge_category(&args, &caller).await,
            "get_job_status" => self.handle_get_job_status(&args).await,
            #[cfg(feature = "graph")]
            "graph_create_entity" => self.handle_graph_create_entity(&args).await,
            #[cfg(feature = "graph")]
            "graph_get_entity" => self.handle_graph_get_entity(&args).await,
            #[cfg(feature = "graph")]
            "graph_list_entities" => self.handle_graph_list_entities(&args).await,
            #[cfg(feature = "graph")]
            "graph_delete_entity" => self.handle_graph_delete_entity(&args).await,
            #[cfg(feature = "graph")]
            "graph_create_relation" => self.handle_graph_create_relation(&args).await,
            #[cfg(feature = "graph")]
            "graph_link_memory" => self.handle_graph_link_memory(&args).await,
            #[cfg(feature = "graph")]
            "graph_get_related_memories" => self.handle_graph_get_related_memories(&args).await,
            #[cfg(feature = "graph")]
            "graph_query" => self.handle_graph_query(&args).await,
            #[cfg(feature = "graph")]
            "graph_aggregate" => self.handle_graph_aggregate(&args).await,
            #[cfg(feature = "graph")]
            "graph_stats" => self.handle_graph_stats(&args).await,
            #[cfg(feature = "graph")]
            "graph_checkpoint" => self.handle_graph_checkpoint(&args).await,
            _ => Err(anyhow::anyhow!("Unknown tool: {}", name)),
        };

        let (text, is_error) = match result {
            Ok(t) => (t, false),
            Err(e) => (format!("Error: {}", e), true),
        };

        let content = vec![ContentBlock::Text(TextContent::new(text))];

        let result = if is_error {
            CallToolResult::error(content)
        } else {
            CallToolResult::success(content)
        };
        Ok(CallToolResponse::Complete(result))
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        tracing::info!(target: "mcp", "tools/list (client 请求工具列表)");
        // SEP-2549：协议 2026-07-28+ 的客户端（如 ZCode discover 生命周期）把
        // ttlMs/cacheScope 当必填字段做 Zod 严格校验，缺失会导致整个 tools/list
        // 结果被拒收（老协议客户端不认识这两个字段，rmcp 会在服务层为老 peer 剥掉）。
        // 工具清单进程内静态，5 分钟 TTL 足够新鲜；Private = 仅同授权上下文可缓存。
        Ok(ListToolsResult {
            tools: self.tool_list(),
            next_cursor: None,
            result_type: Some(ResultType::COMPLETE),
            meta: None,
            ttl_ms: Some(300_000),
            cache_scope: Some(CacheScope::Private),
        })
    }
    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        tracing::info!(target: "mcp", "resources/list (client 请求资源列表)");
        Ok(ListResourcesResult {
            resources: vec![
                Resource::new("memory://stats", "全局记忆统计")
                    .with_description("全部命名空间的记忆统计信息"),
                Resource::new("memory://namespaces", "命名空间列表")
                    .with_description("当前所有命名空间"),
            ],
            next_cursor: None,
            result_type: Some(ResultType::COMPLETE),
            meta: None,
            ttl_ms: Some(300_000),
            cache_scope: Some(CacheScope::Private),
        })
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, McpError> {
        Ok(ListResourceTemplatesResult {
            resource_templates: vec![
                ResourceTemplate::new("memory://recent/{namespace}", "最近记忆")
                    .with_description("指定命名空间最近的记忆"),
                ResourceTemplate::new("memory://consolidations/{namespace}", "近期整合结果")
                    .with_description("指定命名空间近期的记忆整合（Rust 版暂返回空）"),
            ],
            next_cursor: None,
            result_type: Some(ResultType::COMPLETE),
            meta: None,
            ttl_ms: Some(300_000),
            cache_scope: Some(CacheScope::Private),
        })
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        let uri = request.uri.as_str();
        let read = |text: String| {
            ReadResourceResponse::Complete(ReadResourceResult::new(vec![
                ResourceContents::text(text, uri),
            ]))
        };
        let internal_err =
            |e: anyhow::Error| McpError::internal_error(format!("storage error: {}", e), None);

        match uri {
            "memory://stats" => {
                let view = self.storage.ensure_snapshot().await.map_err(internal_err)?;
                let stats = self.stats_json(&view, None);
                Ok(read(serde_json::to_string_pretty(&stats).unwrap_or_default()))
            }
            "memory://namespaces" => {
                let view = self.storage.ensure_snapshot().await.map_err(internal_err)?;
                Ok(read(serde_json::to_string_pretty(&view.namespaces).unwrap_or_default()))
            }
            _ => {
                if let Some(ns) = uri.strip_prefix("memory://recent/") {
                    let view = self.storage.ensure_snapshot().await.map_err(internal_err)?;
                    let filter = MemFilter { namespace: Some(ns), ..Default::default() };
                    let (_, recent) = SQLiteStorage::list_in(&view.rows, &filter, 0, 10);
                    Ok(read(serde_json::to_string_pretty(&recent).unwrap_or_default()))
                } else if uri.starts_with("memory://consolidations/") {
                    // Rust 版尚无整合功能，返回空列表
                    Ok(read("[]".to_string()))
                } else {
                    Err(McpError::resource_not_found(uri.to_string(), None))
                }
            }
        }
    }
}

impl MemoryHandler {
    /// 工具清单。单独成方法是为了能被单测逐个校验 inputSchema——2026-12-23 出过一次事故：
    /// store_memory 的归属字段 schema 被写成了数组，校验严格的服务商（DeepSeek）拒掉了整个请求。
    pub(crate) fn tool_list(&self) -> Vec<Tool> {
        let schema = |props: Value| {
            serde_json::from_value::<Map<String, Value>>(props).unwrap_or_default()
        };
        let names = categories::STANDARD_NAMES;
        let category = json!({"type": "string", "description": format!("信息类型，只能是标准分类之一：{names}。没传或传了别的值 → uncategorized；别名（如 运维待办 / 部署 / 资产清单）自动归入对应标准分类。各项含义见 list_categories")});
        let category_filter = json!({"type": "string", "description": "只看这些分类，多个用逗号分隔"});
        let categories_filter = json!({"type": "array", "items": {"type": "string"}, "description": "只看这些分类（任一命中）"});
        // 只返回 schema 本身。曾经顺手把键名也返回成元组，属性值成了 ["project", {…}] 这样的数组——
        // 不是合法的 JSON Schema，校验严格的服务商（DeepSeek）会拒掉整个请求（有单测逐个工具校验）
        let ownership = |what: &str| json!({"type": "string", "maxLength": 200, "description": what});
        let namespace = json!({"type": "string", "description": "命名空间（项目/租户）"});
        let time_bound = json!({"type": "string", "description": "2026-12-01 或完整时间戳；按库里存的 UTC 时间比较，before 含当天"});

        #[allow(unused_mut)]
        let mut tools = vec![
            Tool::new(
                "store_memory",
                format!("存一条新记忆。content 单条上限 10000 字符（超长截断）。category 只能是标准分类（{names}）：没传或传了别的值 → 归入 uncategorized，别名（如 运维待办 / 部署 / 资产清单）→ 自动归入对应标准分类，后两种情况返回里带 warnings 写明实际落的分类。归属不要塞进 category：namespace = 项目/租户（检索隔离的单位，缺省 default）；project / owner / scope = 属于哪个项目、谁负责、哪一块，可被 search_text / list_memories / bulk_update_memory 按条件过滤。tags = 标签。经本机代理调用是先受理后落库：返回 memory_id 即已受理（status=stored 不代表已落库，通常 1 秒内生效，以 get_memory 回读为准）。memory_id 仅供代理写缓冲层注入，客户端无需传"),
                schema(json!({"type":"object","properties":{"content":{"type":"string","maxLength":10000,"description":"记忆正文，单条上限 10000 字符，超长截断"},"namespace":namespace,"category":category,"tags":{"type":"array","items":{"type":"string"},"description":"标签"},"importance":{"type":"number","description":"重要度 0~1，缺省 0.5"},"project":ownership("归属：属于哪个项目/系统，如 appoint、103"),"owner":ownership("归属：谁负责（人/团队）"),"scope":ownership("归属：范围内的哪一块（模块/环境）"),"memory_id":{"type":"string","description":"可选，代理写缓冲层注入的预生成 UUID；直连客户端无需传"}},"required":["content"]})),
            ),
            Tool::new(
                "search_memory",
                "语义相似度检索（按相似度排序，中文友好）。生产环境用的是字符 bigram 伪嵌入——衡量的是字面重合度，同义改写召回弱，相似度数值普遍偏低（0.2 上下）属正常。top-k 不是穷举：宽主题把 top_k 调到 20+，并换几组关键词分别查。查询串在某条记忆里整串出现时，该条标 match=literal 排在最前，其余 match=semantic；查询嵌入失败时退化为纯字面命中，不报错。过滤参数（都可选）：namespace、category、project、owner、tag、min_importance。查 IP / UUID / 主机名 / 报错原文 / 路径这类确切字面量用 search_text；按条件翻看某类记忆用 list_memories",
                schema(json!({"type":"object","properties":{"query":{"type":"string","description":"查询串；空串 = 按时间倒序返回"},"namespace":namespace,"top_k":{"type":"integer","description":"返回条数上限，默认 10、最大 200；宽主题检索建议 20+"},"category":category_filter,"categories":categories_filter,"project":{"type":"string","description":"只看归属该项目（project 字段整串相等，大小写不敏感）"},"owner":{"type":"string","description":"只看该负责人的"},"tag":{"type":"string","description":"只看带该标签的"},"min_importance":{"type":"number","description":"重要度下限"}},"required":["query"]})),
            ),
            Tool::new(
                "search_text",
                "字面子串检索（大小写不敏感，匹配正文和摘要），毫秒级、不漏检。适合 IP、UUID、主机名、错误码、路径、人名这类确切字面量。query 整串作为一个子串匹配、不拆词：一次查一个确切的词；字面不同的同义写法查不到，这类需求用 search_memory。返回 match_count（命中次数）和 snippet（命中处上下文），按命中次数降序。过滤参数（都可选）：namespace、category、categories、project、owner、tag",
                schema(json!({"type":"object","properties":{"query":{"type":"string","description":"要查找的字面量（子串，大小写不敏感）"},"namespace":namespace,"category":category_filter,"categories":categories_filter,"project":{"type":"string"},"owner":{"type":"string"},"tag":{"type":"string"},"limit":{"type":"integer","description":"返回条数上限，默认 20，最大 200"}},"required":["query"]})),
            ),
            Tool::new(
                "update_memory",
                "更新一条记忆。memory_id 必须是完整 36 位 UUID（不支持前缀）。只传需要改的字段，至少传一个：content（同样受 10000 字符上限，超长截断，改了会重新计算向量）/ importance / category / tags / project / owner / scope。category 只能是标准分类（规则同 store_memory）：别名自动归并，其它值归入 uncategorized，返回的 warnings 会说明。project / owner / scope 传空串 \"\" 表示清空。经本机代理调用时返回 {status: queued}：已受理、后台落库（通常 1 秒内生效），以 get_memory 回读为准。要改多条用 bulk_update_memory / merge_category",
                schema(json!({"type":"object","properties":{"memory_id":{"type":"string","description":"完整 36 位 UUID，不支持前缀"},"content":{"type":"string","maxLength":10000,"description":"更新后的正文"},"importance":{"type":"number"},"category":category,"tags":{"type":"array","items":{"type":"string"},"description":"整体替换标签"},"project":{"type":"string","maxLength":200,"description":"归属项目；传空串清空"},"owner":{"type":"string","maxLength":200,"description":"负责人；传空串清空"},"scope":{"type":"string","maxLength":200,"description":"范围（模块/环境）；传空串清空"}},"required":["memory_id"]})),
            ),
            Tool::new("get_memory", "按 ID 取一条记忆的全文和全部元数据（namespace / category / tags / project / owner / scope / importance / created_at / updated_at）。memory_id 必须是完整的 36 位 UUID（如 ffc45dfb-d812-40fa-bd6f-0c2c56315888）；不支持短前缀/片段匹配，传短 ID 会返回 not_found。完整 ID 以 store/search/list 的返回为准。刚 store 的记忆可能还没落库（经代理调用是异步的），此时返回 not_found，稍后重试", schema(json!({"type":"object","properties":{"memory_id":{"type":"string","description":"完整 36 位 UUID，不支持前缀"}},"required":["memory_id"]}))),
            Tool::new("delete_memory", "Delete a memory by ID（完整 36 位 UUID，不支持前缀）. 经本机代理调用时返回 {status: queued}（已受理、后台落库）。清理低价值记忆的推荐流程：1) list_categories / get_memory_stats 看总量和分类分布；2) list_memories 按 category / 时间分批浏览，每条带 importance、tags、updated_at，便于识别过旧低价值记录；3) 对确认无用的记忆逐条 delete_memory。保留策略：importance>=0.9 的关键决策/安全/架构记忆保留；0.7–0.9 的按时效性判断；<0.7 且长期未更新的可优先清理", schema(json!({"type":"object","properties":{"memory_id":{"type":"string","description":"完整 36 位 UUID，不支持前缀"}},"required":["memory_id"]}))),
            Tool::new(
                "list_memories",
                "按条件翻看记忆（不做相似度），创建时间倒序分页，纯内存毫秒级。不带 namespace = 全部命名空间（与 get_memory_stats 同口径），返回里的 by_namespace 给出当前过滤条件下各命名空间的条数。每条返回完整元数据：id / namespace / category / tags / summary / project / owner / scope / importance / created_at / updated_at；content 只给前 200 字（content_truncated 标明是否截断），全文用 get_memory。过滤参数都可选：namespace、category、categories、project、owner、tag、min_importance、created_after / created_before、updated_after / updated_before。total = 当前条件下的总条数。limit 默认 20、上限 200。适合：复核某类记忆、清理低价值记忆、按归属梳理一个项目的记忆",
                schema(json!({"type":"object","properties":{"namespace":namespace,"limit":{"type":"integer","description":"每页条数，默认 20，最大 200"},"offset":{"type":"integer","description":"偏移，默认 0"},"category":category_filter,"categories":categories_filter,"project":{"type":"string"},"owner":{"type":"string"},"tag":{"type":"string"},"min_importance":{"type":"number"},"created_after":time_bound,"created_before":time_bound,"updated_after":time_bound,"updated_before":time_bound}})),
            ),
            Tool::new(
                "get_memory_stats",
                "全库统计，纯内存毫秒级：total_memories、by_category（各分类条数）、by_namespace（各命名空间条数）、namespaces（已登记的命名空间）、unconsolidated_count、vector_count（有向量的条数）、with_ownership（填了 project/owner/scope 的条数），以及诊断信息 snapshot（内存快照状态）和 embedding（当前嵌入方式）。不带 namespace = 全库；带了只统计该命名空间（all_namespaces_total 仍是全库数）。读工具全部走内存快照：排查「检索慢 / 超时」先看 snapshot，loaded=false 或 reloading=true 说明刚重启或在重载",
                schema(json!({"type":"object","properties":{"namespace":namespace}})),
            ),
            Tool::new(
                "list_categories",
                "分类体检，纯内存：standard（每个标准分类的说明、条数、最近使用时间）、uncategorized 条数、non_standard（库里现存但不在标准里的分类：条数、是否只有一条、写入时会不会被别名自动归并）、aliases（别名表）、recent_changes（最近的分类变更：谁、何时、把哪条从什么改成什么）。写入时 category 不受控的来源会不断产生 uncategorized——用它发现漂移，再用 merge_category / bulk_update_memory 归并。可选 namespace 只看该命名空间",
                schema(json!({"type":"object","properties":{"namespace":namespace,"recent_changes":{"type":"integer","description":"返回最近多少条分类变更，默认 20"}}})),
            ),
            Tool::new(
                "bulk_update_memory",
                "批量修改一组记忆的分类 / 归属（代替几十次 update_memory）。目标二选一：memory_ids（ID 数组，最多 2000 个）或 filter（命中该条件的全部记忆）。要改的字段：category（必须是标准分类，别名可）、project / owner / scope（传 \"\" 清空）。先带 dry_run=true 预演：返回命中条数、分类迁移汇总 moves（从哪个分类、多少条）、样例 ID，不改数据。确认后去掉 dry_run：立即返回 job_id，后台一次事务落库，用 get_job_status 查最终结果（updated / missing / error）。分类变化逐条记审计（list_categories 的 recent_changes 可查）。本工具同步转发、不经代理写队列：后端不可达时直接报错，不会入队重放",
                schema(json!({"type":"object","properties":{"memory_ids":{"type":"array","items":{"type":"string"},"description":"要点名的记忆 ID（完整 UUID），与 filter 二选一"},"filter":{"type":"object","description":"按条件命中要改的记忆，与 memory_ids 二选一","properties":{"namespace":{"type":"string"},"category":{"type":"string"},"categories":{"type":"array","items":{"type":"string"}},"project":{"type":"string"},"owner":{"type":"string"},"tag":{"type":"string"},"created_after":time_bound,"created_before":time_bound,"updated_after":time_bound,"updated_before":time_bound}},"category":category,"project":{"type":"string","maxLength":200,"description":"归属项目；传空串清空"},"owner":{"type":"string","maxLength":200,"description":"负责人；传空串清空"},"scope":{"type":"string","maxLength":200,"description":"范围（模块/环境）；传空串清空"},"dry_run":{"type":"boolean","description":"true 只预演，不改数据"}}})),
            ),
            Tool::new(
                "merge_category",
                "把一个分类整体并入标准分类（bulk_update_memory 的快捷方式），用于归并历史遗留分类：如 source=运维待办 → target=todo。source 不必是标准分类，target 必须是。可选 namespace 只并该命名空间。dry_run=true 只预演（返回命中条数与样例 ID）。执行后立即返回 job_id，用 get_job_status 查结果。分类变化逐条记审计",
                schema(json!({"type":"object","properties":{"source":{"type":"string","description":"要被并入的分类名（库里现存的任意分类）"},"target":{"type":"string","description":format!("并入的标准分类：{names}")},"namespace":namespace,"dry_run":{"type":"boolean","description":"true 只预演，不改数据"}},"required":["source","target"]})),
            ),
            Tool::new(
                "get_job_status",
                "查 bulk_update_memory / merge_category 的执行结果。传 job_id 查单个：status（running / done / failed）、outcome（matched / updated / category_changed / missing）、error、moves（分类迁移汇总）、source（谁发起的）；不传则列最近 20 个任务。任务记录只在服务端内存里（保留最近 200 个，重启即清）",
                schema(json!({"type":"object","properties":{"job_id":{"type":"string","description":"批量任务 ID；不传 = 列出最近的任务"}}})),
            ),
        ];

        #[cfg(feature = "graph")]
        if self.graph.is_some() {
            tools.extend([
                Tool::new("graph_create_entity", "Create a knowledge graph entity (label 可任意扩展：预设外 label 首次写入自动建表，属性键自动加列，值统一按字符串存储；label 须为 [A-Za-z_][A-Za-z0-9_]* 标识符)", schema(json!({"type":"object","properties":{"label":{"type":"string","pattern":"^[A-Za-z_][A-Za-z0-9_]*$"},"name":{"type":"string"},"properties":{"type":"object","description":"任意键值对，值按字符串存储","additionalProperties":true}},"required":["label","name"]}))),
                Tool::new("graph_get_entity", "Get a graph entity", schema(json!({"type":"object","properties":{"label":{"type":"string"},"name":{"type":"string"}},"required":["label","name"]}))),
                Tool::new("graph_list_entities", "List entities", schema(json!({"type":"object","properties":{"label":{"type":"string"},"limit":{"type":"integer"}},"required":["label"]}))),
                Tool::new("graph_delete_entity", "Delete a graph entity", schema(json!({"type":"object","properties":{"label":{"type":"string"},"name":{"type":"string"}},"required":["label","name"]}))),
                Tool::new("graph_create_relation", "Create a relation", schema(json!({"type":"object","properties":{"relation":{"type":"string"},"source_label":{"type":"string"},"source_name":{"type":"string"},"target_label":{"type":"string"},"target_name":{"type":"string"}},"required":["relation","source_label","source_name","target_label","target_name"]}))),
                Tool::new("graph_link_memory", "Link entity to memory", schema(json!({"type":"object","properties":{"entity_label":{"type":"string"},"entity_name":{"type":"string"},"memory_id":{"type":"string"},"content_preview":{"type":"string"}},"required":["entity_label","entity_name","memory_id"]}))),
                Tool::new("graph_get_related_memories", "Get memory IDs linked to an entity", schema(json!({"type":"object","properties":{"label":{"type":"string"},"name":{"type":"string"}},"required":["label","name"]}))),
                Tool::new("graph_query", "Execute read-only Cypher", schema(json!({"type":"object","properties":{"cypher":{"type":"string"}},"required":["cypher"]}))),
                Tool::new("graph_aggregate", "Aggregate by property", schema(json!({"type":"object","properties":{"label":{"type":"string"},"group_by":{"type":"string"}},"required":["label","group_by"]}))),
                Tool::new("graph_stats", "Get graph statistics", schema(json!({"type":"object"}))),
                Tool::new("graph_checkpoint", "Manually trigger Kùzu CHECKPOINT", schema(json!({"type":"object"}))),
            ]);
        }

        tools
    }
}

// 参数解析小工具
fn text_arg<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// 归属字段（新建记忆）：没给、空白都算没有
fn ownership_of(args: &Value, key: &str) -> Option<String> {
    text_arg(args, key).map(|v| v.chars().take(MAX_OWNERSHIP_LENGTH).collect())
}

/// 归属字段（修改记忆）：传了就改，空串表示清空
fn ownership_patch(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(|v| v.trim().chars().take(MAX_OWNERSHIP_LENGTH).collect())
}

/// 记忆的完整 JSON：序列化字段之外补一个 `tags`（与 topics 同值，对齐 store_memory 的入参名）
fn memory_json(m: &Memory) -> Value {
    let mut v = serde_json::to_value(m).unwrap_or(Value::Null);
    if let Some(obj) = v.as_object_mut() {
        obj.insert("tags".to_string(), json!(m.topics));
    }
    v
}

/// 从请求的 `_meta` 里取调用方标识（客户端名 @ 工作区目录名），写进分类变更审计。
/// 取不到就是 "unknown"——审计宁可记 unknown，也不阻塞写入。
fn caller_from_meta(meta: Option<&Value>) -> String {
    let client = meta
        .and_then(|m| m.get("io.modelcontextprotocol/clientInfo"))
        .and_then(|v| v.get("name"))
        .and_then(Value::as_str);
    let workspace = meta
        .and_then(|m| m.get("com.zcode/request-context"))
        .and_then(|v| v.get("workspace_path"))
        .and_then(Value::as_str)
        .map(|p| {
            // 两种分隔符都认：服务端跑在 Linux 上，Path::file_name 不认 Windows 路径里的反斜杠
            p.trim_end_matches(['/', '\\'])
                .rsplit(['/', '\\'])
                .next()
                .filter(|s| !s.is_empty())
                .unwrap_or(p)
                .to_string()
        });
    let caller = match (client, workspace) {
        (Some(c), Some(w)) => format!("{c}@{w}"),
        (Some(c), None) => c.to_string(),
        (None, Some(w)) => w,
        (None, None) => "unknown".to_string(),
    };
    caller.chars().take(MAX_CALLER_LENGTH).collect()
}

/// 工具参数里的过滤条件（持有字符串，借给 [`MemFilter`]）
#[derive(Default)]
struct FilterOwned {
    namespace: Option<String>,
    categories: Vec<String>,
    project: Option<String>,
    owner: Option<String>,
    tag: Option<String>,
    created_after: Option<String>,
    created_before: Option<String>,
    updated_after: Option<String>,
    updated_before: Option<String>,
}

impl FilterOwned {
    /// 从参数对象里取过滤条件。空串一律当没给；
    /// `category` 接受字符串（逗号分隔多个）或数组，`categories` 接受数组。
    /// 时间界原样保存，怎么比较见 `storage::in_bound`
    fn from_args(args: &Value) -> Self {
        let text = |key: &str| text_arg(args, key).map(String::from);
        let mut categories = Vec::new();
        for key in ["category", "categories"] {
            match args.get(key) {
                Some(Value::String(s)) => categories.extend(
                    s.split(',')
                        .map(|c| c.trim())
                        .filter(|c| !c.is_empty())
                        .map(String::from),
                ),
                Some(Value::Array(a)) => categories.extend(
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(|c| c.trim())
                        .filter(|c| !c.is_empty())
                        .map(String::from),
                ),
                _ => {}
            }
        }
        categories.sort();
        categories.dedup();
        Self {
            namespace: text("namespace"),
            categories,
            project: text("project"),
            owner: text("owner"),
            tag: text("tag"),
            created_after: text("created_after"),
            created_before: text("created_before"),
            updated_after: text("updated_after"),
            updated_before: text("updated_before"),
        }
    }

    fn filter(&self, min_importance: Option<f64>) -> MemFilter<'_> {
        MemFilter {
            namespace: self.namespace.as_deref(),
            categories: (!self.categories.is_empty()).then_some(self.categories.as_slice()),
            project: self.project.as_deref(),
            owner: self.owner.as_deref(),
            tag: self.tag.as_deref(),
            min_importance,
            created_after: self.created_after.as_deref(),
            created_before: self.created_before.as_deref(),
            updated_after: self.updated_after.as_deref(),
            updated_before: self.updated_before.as_deref(),
        }
    }

    /// 实际生效的过滤条件，回给调用方核对
    fn summary(&self) -> Value {
        let mut o = Map::new();
        let mut put = |k: &str, v: &Option<String>| {
            if let Some(v) = v {
                o.insert(k.to_string(), json!(v));
            }
        };
        put("namespace", &self.namespace);
        put("project", &self.project);
        put("owner", &self.owner);
        put("tag", &self.tag);
        put("created_after", &self.created_after);
        put("created_before", &self.created_before);
        put("updated_after", &self.updated_after);
        put("updated_before", &self.updated_before);
        if !self.categories.is_empty() {
            o.insert("categories".to_string(), json!(self.categories));
        }
        Value::Object(o)
    }
}

/// 批量修改会改哪些字段（回给调用方核对；归属字段为 null = 清空）
fn patch_changes_json(patch: &BulkPatch) -> Value {
    let mut o = Map::new();
    if let Some(c) = &patch.category {
        o.insert("category".to_string(), json!(c));
    }
    for (key, v) in [
        ("project", &patch.project),
        ("owner", &patch.owner),
        ("scope", &patch.scope),
    ] {
        if let Some(v) = v {
            o.insert(key.to_string(), if v.is_empty() { Value::Null } else { json!(v) });
        }
    }
    Value::Object(o)
}

// 核心记忆工具
impl MemoryHandler {
    async fn handle_store_memory(&self, args: &Value) -> Result<String> {
        let content = args["content"]
            .as_str()
            .unwrap_or("")
            .chars()
            .take(MAX_CONTENT_LENGTH)
            .collect::<String>();
        if content.is_empty() {
            return Ok(json!({"error": "content is required"}).to_string());
        }
        let namespace = text_arg(args, "namespace").unwrap_or("default").to_string();
        // 分类只认标准分类：没传 / 别名 / 其它 → uncategorized / 别名目标 / uncategorized，
        // 后两种带 warning，告诉调用方实际落的是什么
        let decision = categories::normalize(args["category"].as_str());
        let warnings: Vec<String> = decision.warning.into_iter().collect();
        let importance = args["importance"].as_f64().unwrap_or(0.5).clamp(0.0, 1.0);
        let tags: Vec<String> = args["tags"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        let mut memory = Memory::new(content, namespace.clone(), decision.category.clone());
        memory.importance = importance;
        memory.topics = tags;
        memory.project = ownership_of(args, "project");
        memory.owner = ownership_of(args, "owner");
        memory.scope = ownership_of(args, "scope");
        // 可选 memory_id：代理写缓冲队列本地预生成 ID 后注入，保证代理即时 ACK
        // 返回的 ID 与后端落库 ID 一致（否则客户端拿到的 ID 无法 update/delete）。
        // 仅接受合法 UUID v4 格式，非法值静默忽略走服务端生成。
        if let Some(provided) = args["memory_id"].as_str() {
            if uuid::Uuid::parse_str(provided).is_ok() {
                memory.id = provided.to_string();
            }
        }

        // 规则抽取实体（词典 + 命名空间骨架），结果随记忆落 SQLite entities 列
        let hits = crate::extract::extract(
            &memory.content,
            &namespace,
            &memory.topics,
            &self.config.graph.rules,
        );
        memory.entities = hits.iter().map(|h| h.display()).collect();

        // 嵌入：embedding 服务器在线时用真实向量，否则字符 bigram 伪嵌入
        let embedding = self.embed_text(&memory.content).await?;
        let to_store = memory.clone();
        let id = self.run_write(move |s| s.store(&to_store, Some(&embedding))).await?;
        tracing::info!(
            target: "memory::store",
            memory_id = %id,
            namespace = %namespace,
            category = %memory.category,
            importance = importance,
            entities = ?memory.entities,
            warnings = ?warnings,
            content_preview = %memory.content.chars().take(60).collect::<String>(),
            "memory stored"
        );

        // 自动入图：为每个命中实体建节点（幂等，label 表按需自动供给）并 link 到
        // MemoryRef；失败仅告警不影响记忆落库
        #[cfg(feature = "graph")]
        let graph_linked: usize = {
            let mut linked = 0usize;
            if let (Some(gdb), true) = (&self.graph, self.config.graph.auto_extract) {
                for hit in &hits {
                    let preview = memory.content.chars().take(200).collect::<String>();
                    if let Err(e) = graph::create_entity(
                        gdb,
                        &hit.label,
                        &hit.name,
                        &std::collections::HashMap::new(),
                    ) {
                        tracing::warn!(target: "graph", label=%hit.label, name=%hit.name, error=%e, "create_entity failed");
                        continue;
                    }
                    match graph::link_memory(gdb, &hit.label, &hit.name, &id, &preview) {
                        Ok(_) => linked += 1,
                        Err(e) => tracing::warn!(target: "graph", label=%hit.label, name=%hit.name, error=%e, "link_memory failed"),
                    }
                }
                tracing::info!(target: "graph", memory_id=%id, linked=linked, entities=?memory.entities, "store auto-graph done");
            }
            linked
        };

        let mut resp = json!({
            "memory_id": id,
            "namespace": namespace,
            "category": memory.category,
            "project": memory.project,
            "owner": memory.owner,
            "scope": memory.scope,
            "status": "stored",
        });
        #[cfg(feature = "graph")]
        {
            resp["graph_linked"] = json!(graph_linked);
        }
        if !warnings.is_empty() {
            resp["warnings"] = json!(warnings);
        }
        Ok(resp.to_string())
    }

    async fn handle_search_memory(&self, args: &Value) -> Result<String> {
        let started = Instant::now();
        let query = args["query"].as_str().unwrap_or("");
        let top_k = (args["top_k"].as_u64().unwrap_or(10) as usize).min(MAX_RESULTS);
        let owned = FilterOwned::from_args(args);
        let filter = owned.filter(args["min_importance"].as_f64());

        // 快照：常驻内存，读路径不碰 SQLite。刚启动尚未就绪时等首次加载；
        // 外部进程直写库后由后台巡检重载，期间照常用旧快照
        let view = self.storage.ensure_snapshot().await?;
        let rows = &view.rows;
        let wait_ms = started.elapsed().as_millis() as u64;

        // 空查询：按时间倒序返回（沿用旧行为）
        if query.trim().is_empty() {
            let (_, recent) = SQLiteStorage::list_in(rows, &filter, 0, top_k);
            let out: Vec<Value> = recent
                .iter()
                .map(|m| {
                    json!({
                        "id": m.id,
                        "content": m.content,
                        "summary": m.summary,
                        "similarity": 0.0,
                        "match": "recent",
                        "category": m.category,
                        "namespace": m.namespace,
                        "importance": m.importance,
                        "created_at": m.created_at,
                    })
                })
                .collect();
            return Ok(serde_json::to_string_pretty(&out)?);
        }

        let mut semantic: Vec<MemorySearchResult> = Vec::new();
        let mut mode = "keyword";
        let mut embed_ms = 0u64;
        let mut db_ms = 0u64;

        // ① 语义路径：库里有向量时编码查询并在内存里打分；嵌入失败不报错，降级为字面检索
        if rows.iter().any(|r| !r.emb.is_empty()) {
            let t = Instant::now();
            match self.embed_text(query).await {
                Ok(emb) => {
                    embed_ms = t.elapsed().as_millis() as u64;
                    let t2 = Instant::now();
                    semantic = SQLiteStorage::search_in(rows, &emb, &filter, top_k);
                    db_ms = t2.elapsed().as_millis() as u64;
                    if !semantic.is_empty() {
                        mode = "semantic";
                    }
                }
                Err(e) => {
                    embed_ms = t.elapsed().as_millis() as u64;
                    tracing::warn!(
                        target: "memory::search",
                        error = %e,
                        "查询嵌入失败，降级为字面检索"
                    );
                }
            }
        }

        // ② 字面命中：始终做一次（内存扫描），把语义漏掉的精确匹配补到最前
        let t3 = Instant::now();
        let literal = SQLiteStorage::search_text_in(rows, query.trim(), &filter, 5);
        let literal_ms = t3.elapsed().as_millis() as u64;

        let mut out: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for hit in &literal {
            seen.insert(hit.memory.id.clone());
            out.push(json!({
                "id": hit.memory.id,
                "content": hit.memory.content,
                "summary": hit.memory.summary,
                "similarity": 0.0,
                "match": "literal",
                "match_count": hit.match_count,
                "snippet": hit.snippet,
                "category": hit.memory.category,
                "namespace": hit.memory.namespace,
                "importance": hit.memory.importance,
                "created_at": hit.memory.created_at,
            }));
        }
        for r in &semantic {
            if out.len() >= top_k {
                break;
            }
            if !seen.insert(r.memory.id.clone()) {
                continue;
            }
            out.push(json!({
                "id": r.memory.id,
                "content": r.memory.content,
                "summary": r.memory.summary,
                "similarity": (r.similarity * 10000.0).round() / 10000.0,
                "match": "semantic",
                "category": r.memory.category,
                "namespace": r.memory.namespace,
                "importance": r.memory.importance,
                "created_at": r.memory.created_at,
            }));
        }
        out.truncate(top_k);

        tracing::info!(
            target: "memory::search",
            query = %query.chars().take(60).collect::<String>(),
            filters = %owned.summary(),
            top_k = top_k,
            hits = out.len(),
            mode = mode,
            snapshot_rows = rows.len(),
            wait_ms = wait_ms,
            embed_ms = embed_ms,
            db_ms = db_ms,
            literal_ms = literal_ms,
            total_ms = started.elapsed().as_millis() as u64,
            top_similarity = semantic.first().map(|r| (r.similarity * 10000.0).round() / 10000.0),
            "memory search"
        );
        Ok(serde_json::to_string_pretty(&out)?)
    }

    async fn handle_search_text(&self, args: &Value) -> Result<String> {
        let started = Instant::now();
        let query = args["query"].as_str().unwrap_or("");
        if query.trim().is_empty() {
            anyhow::bail!("query 不能为空");
        }
        let limit = (args["limit"].as_u64().unwrap_or(20) as usize).min(MAX_RESULTS);
        let owned = FilterOwned::from_args(args);
        let filter = owned.filter(None);

        // 快照常驻内存：字面检索是纯内存扫描，不读盘
        let view = self.storage.ensure_snapshot().await?;
        let hits = SQLiteStorage::search_text_in(&view.rows, query.trim(), &filter, limit);
        let out: Vec<Value> = hits
            .iter()
            .map(|h| {
                json!({
                    "id": h.memory.id,
                    "namespace": h.memory.namespace,
                    "category": h.memory.category,
                    "importance": h.memory.importance,
                    "created_at": h.memory.created_at,
                    "updated_at": h.memory.updated_at,
                    "match_count": h.match_count,
                    "snippet": h.snippet,
                    "content": h.memory.content,
                })
            })
            .collect();

        tracing::info!(
            target: "memory::search_text",
            query = %query.chars().take(60).collect::<String>(),
            filters = %owned.summary(),
            hits = out.len(),
            snapshot_rows = view.rows.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "literal search"
        );
        Ok(serde_json::to_string_pretty(&out)?)
    }

    async fn handle_update_memory(&self, args: &Value, caller: &str) -> Result<String> {
        let memory_id = text_arg(args, "memory_id")
            .ok_or_else(|| anyhow::anyhow!("memory_id is required"))?
            .to_string();
        let mut patch = MemoryPatch {
            // 空串不当成「清空正文」，一律视作没给
            content: args["content"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(|s| s.chars().take(MAX_CONTENT_LENGTH).collect::<String>()),
            importance: args["importance"].as_f64().map(|v| v.clamp(0.0, 1.0)),
            ..Default::default()
        };
        let mut warnings = Vec::new();
        // category：传了才改，归一规则与 store_memory 一致
        if let Some(raw) = text_arg(args, "category") {
            let decision = categories::normalize(Some(raw));
            warnings.extend(decision.warning);
            patch.category = Some(decision.category);
        }
        if let Some(Value::Array(a)) = args.get("tags") {
            patch.tags = Some(
                a.iter()
                    .filter_map(|v| v.as_str())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
            );
        }
        // 归属字段：传了就改，空串表示清空
        patch.project = ownership_patch(args, "project");
        patch.owner = ownership_patch(args, "owner");
        patch.scope = ownership_patch(args, "scope");
        if patch.content.is_none()
            && patch.importance.is_none()
            && patch.category.is_none()
            && patch.tags.is_none()
            && patch.project.is_none()
            && patch.owner.is_none()
            && patch.scope.is_none()
        {
            anyhow::bail!("没有给任何要修改的字段（content / importance / category / tags / project / owner / scope）");
        }
        if let Some(c) = &patch.content {
            patch.new_embedding = Some(self.embed_text(c).await?);
        }

        let source = format!("update_memory via {caller}");
        let target_id = memory_id.clone();
        let updated = self.run_write(move |s| s.update(&target_id, &patch, &source)).await?;
        match updated {
            Some(m) => {
                tracing::info!(
                    target: "memory::update",
                    memory_id = %m.id,
                    category = %m.category,
                    importance = m.importance,
                    warnings = ?warnings,
                    content_preview = %m.content.chars().take(60).collect::<String>(),
                    "memory updated"
                );
                let mut resp = json!({
                    "memory_id": m.id,
                    "status": "updated",
                    "category": m.category,
                    "content": m.content.chars().take(PREVIEW_CHARS).collect::<String>(),
                });
                if !warnings.is_empty() {
                    resp["warnings"] = json!(warnings);
                }
                Ok(resp.to_string())
            }
            None => {
                tracing::warn!(target: "memory::update", memory_id = %memory_id, "update failed: memory not found");
                Ok(json!({"error": format!("memory not found: {}", memory_id)}).to_string())
            }
        }
    }

    async fn handle_get_memory(&self, args: &Value) -> Result<String> {
        let id = text_arg(args, "memory_id").unwrap_or("");
        // 只查内存快照：请求路径不碰 SQLite
        let view = self.storage.ensure_snapshot().await?;
        match view.rows.iter().find(|r| r.memory.id == id) {
            Some(r) => {
                tracing::debug!(target: "memory::get", memory_id = %id, "memory fetched");
                Ok(serde_json::to_string_pretty(&memory_json(&r.memory))?)
            }
            None => {
                tracing::warn!(target: "memory::get", memory_id = %id, "memory not found");
                Ok(json!({"error": "not_found"}).to_string())
            }
        }
    }

    async fn handle_delete_memory(&self, args: &Value) -> Result<String> {
        let id = text_arg(args, "memory_id").unwrap_or("").to_string();
        let deleted_id = id.clone();
        let deleted = self.run_write(move |s| s.delete(&deleted_id)).await?;
        // 联动清理图谱 MemoryRef 节点及其全部边，防孤儿；失败仅告警不影响删除结果
        #[cfg(feature = "graph")]
        let graph_cleaned: bool = if let (Some(gdb), true) = (&self.graph, self.config.graph.enabled) {
            match graph::delete_memory_ref(gdb, &id) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(target: "graph", memory_id = %id, error = %e, "delete_memory_ref failed");
                    false
                }
            }
        } else {
            false
        };
        #[cfg(not(feature = "graph"))]
        let graph_cleaned = false;
        if deleted {
            tracing::info!(
                target: "memory::delete",
                memory_id = %id,
                graph_ref_removed = graph_cleaned,
                "memory deleted"
            );
        } else {
            tracing::warn!(target: "memory::delete", memory_id = %id, "delete failed: memory not found");
        }
        Ok(json!({"memory_id": id, "status": if deleted { "deleted" } else { "not_found" }}).to_string())
    }

    async fn handle_list_memories(&self, args: &Value) -> Result<String> {
        let limit = (args["limit"].as_u64().unwrap_or(20) as usize).min(MAX_RESULTS);
        let offset = args["offset"].as_u64().unwrap_or(0) as usize;
        let min_importance = args["min_importance"].as_f64();
        let owned = FilterOwned::from_args(args);
        let filter = owned.filter(min_importance);

        // 不带 namespace = 全部命名空间，与 get_memory_stats 同口径
        let view = self.storage.ensure_snapshot().await?;
        let (total, page) = SQLiteStorage::list_in(&view.rows, &filter, offset, limit);
        let memories: Vec<Value> = page
            .iter()
            .map(|m| {
                let chars = m.content.chars().count();
                let mut v = memory_json(m);
                v["content_chars"] = json!(chars);
                v["content_truncated"] = json!(chars > PREVIEW_CHARS);
                v["content"] = json!(m.content.chars().take(PREVIEW_CHARS).collect::<String>());
                v
            })
            .collect();
        // 给了 namespace：带上该命名空间的总数（不带其它条件），便于知道还剩多少没翻到
        let namespace_total = owned.namespace.as_deref().map(|ns| {
            SQLiteStorage::stats_in(
                &view.rows,
                &MemFilter { namespace: Some(ns), ..Default::default() },
            )
            .total
        });
        // 没给 namespace：给出当前条件下各命名空间的分布，不必再调一次 get_memory_stats
        let by_namespace = owned
            .namespace
            .is_none()
            .then(|| SQLiteStorage::stats_in(&view.rows, &filter).by_namespace);

        Ok(json!({
            "memories": memories,
            "total": total,
            "namespace": owned.namespace,
            "namespace_total": namespace_total,
            "by_namespace": by_namespace,
            "filters": owned.summary(),
            "limit": limit,
            "offset": offset,
        })
        .to_string())
    }

    /// 统计结果（纯内存）。`get_memory_stats` 与 memory://stats 资源共用同一口径
    fn stats_json(&self, view: &SnapshotView, namespace: Option<&str>) -> Value {
        let stats = SQLiteStorage::stats_in(
            &view.rows,
            &MemFilter { namespace, ..Default::default() },
        );
        let all = (namespace.is_some())
            .then(|| SQLiteStorage::stats_in(&view.rows, &MemFilter::default()).total);
        let embedding = match &self.embedding {
            Some(c) => json!({
                "provider": c.provider_name(),
                "model": c.model_name(),
                "dimensions": c.dimensions,
                "base_url": c.base_url(),
            }),
            None => json!({
                "provider": "pseudo-bigram",
                "model": "char-bigram",
                "dimensions": self.storage.embedding_dim(),
            }),
        };
        json!({
            "namespace": namespace,
            "total_memories": stats.total,
            "all_namespaces_total": all,
            "by_category": stats.by_category,
            "by_namespace": stats.by_namespace,
            "namespaces": view.namespaces,
            "unconsolidated_count": stats.unconsolidated,
            "vector_count": stats.vector_count,
            "with_ownership": stats.with_ownership,
            "embedding_space": view.meta.get(crate::embedding::META_EMBEDDING_SPACE),
            "snapshot": self.storage.snapshot_status(),
            "embedding": embedding,
        })
    }

    async fn handle_get_stats(&self, args: &Value) -> Result<String> {
        let namespace = text_arg(args, "namespace");
        let view = self.storage.ensure_snapshot().await?;
        Ok(serde_json::to_string_pretty(&self.stats_json(&view, namespace))?)
    }

    /// 分类体检：标准分类的使用情况、库里现存的非标准分类、最近的分类变更。纯内存
    async fn handle_list_categories(&self, args: &Value) -> Result<String> {
        let namespace = text_arg(args, "namespace");
        let limit = (args["recent_changes"].as_u64().unwrap_or(20) as usize).min(crate::storage::CATEGORY_CHANGE_RING);
        let view = self.storage.ensure_snapshot().await?;
        let filter = MemFilter { namespace, ..Default::default() };
        let stats = SQLiteStorage::stats_in(&view.rows, &filter);

        // 各分类最近一次更新
        let mut last_used: HashMap<&str, &str> = HashMap::new();
        for r in view.rows.iter().filter(|r| filter.matches(&r.memory)) {
            let slot = last_used.entry(r.memory.category.as_str()).or_insert("");
            if r.memory.updated_at.as_str() > *slot {
                *slot = r.memory.updated_at.as_str();
            }
        }
        let count_of = |name: &str| stats.by_category.get(name).copied().unwrap_or(0);
        let last_of = |name: &str| last_used.get(name).copied();

        let standard: Vec<Value> = categories::STANDARD_CATEGORIES
            .iter()
            .map(|c| {
                json!({
                    "category": c.name,
                    "description": c.description,
                    "count": count_of(c.name),
                    "last_used": last_of(c.name),
                })
            })
            .collect();

        // 库里现存、但不在标准里的分类：按条数降序。这些只能靠 merge_category 归并
        let mut non_standard: Vec<Value> = stats
            .by_category
            .iter()
            .filter(|(name, _)| !categories::is_standard(name) && name.as_str() != categories::UNCATEGORIZED)
            .map(|(name, count)| {
                json!({
                    "category": name,
                    "count": count,
                    "last_used": last_used.get(name.as_str()),
                    "singleton": *count == 1,
                    "alias_target": categories::alias_target(name),
                })
            })
            .collect();
        non_standard.sort_by_key(|v| std::cmp::Reverse(v["count"].as_i64().unwrap_or(0)));
        let non_standard_memories: i64 = non_standard
            .iter()
            .map(|v| v["count"].as_i64().unwrap_or(0))
            .sum();

        let non_standard_categories = non_standard.len();

        // 最近的分类变更（进程内存里的环形缓冲）；给了 namespace 就只看该命名空间里还存在的记忆
        let recent: Vec<Value> = self
            .storage
            .recent_category_changes(limit)
            .into_iter()
            .filter(|c| {
                namespace.map_or(true, |ns| {
                    view.rows
                        .iter()
                        .any(|r| r.memory.id == c.memory_id && r.memory.namespace == ns)
                })
            })
            .map(|c| serde_json::to_value(&c).unwrap_or(Value::Null))
            .collect();
        let aliases: Vec<Value> = categories::aliases()
            .iter()
            .map(|(alias, target)| json!({"alias": alias, "target": target}))
            .collect();

        Ok(json!({
            "namespace": namespace,
            "total": stats.total,
            "standard": standard,
            "uncategorized": {
                "count": count_of(categories::UNCATEGORIZED),
                "last_used": last_of(categories::UNCATEGORIZED),
            },
            "non_standard": non_standard,
            "non_standard_categories": non_standard_categories,
            "non_standard_memories": non_standard_memories,
            "aliases": aliases,
            "recent_changes": recent,
        })
        .to_string())
    }

    async fn handle_bulk_update_memory(&self, args: &Value, caller: &str) -> Result<String> {
        // memory_ids：ID 数组（也接受逗号分隔的字符串）
        let split_ids = |pieces: std::str::Split<char>| {
            pieces
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<String>>()
        };
        let memory_ids = match args.get("memory_ids") {
            Some(Value::Array(a)) => Some(
                a.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<String>>(),
            ),
            Some(Value::String(s)) => Some(split_ids(s.split(','))),
            _ => None,
        };
        let filter = args
            .get("filter")
            .filter(|f| f.as_object().is_some_and(|o| !o.is_empty()));
        let named = memory_ids.as_ref().filter(|ids| !ids.is_empty());
        match (named, filter) {
            (Some(_), Some(_)) => anyhow::bail!("memory_ids 与 filter 只能给一个"),
            (None, None) => {
                anyhow::bail!("必须给 memory_ids（ID 数组）或 filter（条件对象）之一，且不能为空")
            }
            _ => {}
        }
        if let Some(ids) = named {
            if ids.len() > MAX_BULK_IDS {
                anyhow::bail!("一次最多点名 {} 条，当前 {} 条；更多的用 filter", MAX_BULK_IDS, ids.len());
            }
        }
        let (patch, warnings) = Self::bulk_patch_from_args(args)?;
        self.run_bulk(
            "bulk_update_memory",
            memory_ids,
            filter,
            patch,
            args["dry_run"].as_bool().unwrap_or(false),
            caller,
            warnings,
        )
        .await
    }

    async fn handle_merge_category(&self, args: &Value, caller: &str) -> Result<String> {
        let source = text_arg(args, "source")
            .ok_or_else(|| anyhow::anyhow!("必须给 source（要被并入的分类名）"))?
            .to_string();
        let raw_target = text_arg(args, "target")
            .ok_or_else(|| anyhow::anyhow!("必须给 target（标准分类）"))?;
        let decision = categories::normalize(Some(raw_target));
        if decision.category == categories::UNCATEGORIZED && decision.warning.is_some() {
            anyhow::bail!(
                "target「{}」不是标准分类。可选：{}（见 list_categories）",
                raw_target,
                categories::STANDARD_NAMES
            );
        }
        if source.eq_ignore_ascii_case(&decision.category) {
            anyhow::bail!("source 与 target 相同，无需合并");
        }
        let namespace = text_arg(args, "namespace");
        let filter = json!({"namespace": namespace, "category": source});
        let patch = BulkPatch { category: Some(decision.category), ..Default::default() };
        self.run_bulk(
            "merge_category",
            None,
            Some(&filter),
            patch,
            args["dry_run"].as_bool().unwrap_or(false),
            caller,
            decision.warning.into_iter().collect(),
        )
        .await
    }

    /// 批量修改要改的字段：参数校验在这里做一次，bulk_update_memory 与 merge_category 共用
    fn bulk_patch_from_args(args: &Value) -> Result<(BulkPatch, Vec<String>)> {
        let mut patch = BulkPatch::default();
        let mut warnings = Vec::new();
        if let Some(raw) = text_arg(args, "category") {
            // 批量操作的目标分类必须是标准分类：拼错时不能悄悄把几百条记录挪进 uncategorized
            let decision = categories::normalize(Some(raw));
            if decision.category == categories::UNCATEGORIZED && decision.warning.is_some() {
                anyhow::bail!(
                    "category「{}」不是标准分类。可选：{}（见 list_categories）",
                    raw,
                    categories::STANDARD_NAMES
                );
            }
            warnings.extend(decision.warning);
            patch.category = Some(decision.category);
        }
        patch.project = ownership_patch(args, "project");
        patch.owner = ownership_patch(args, "owner");
        patch.scope = ownership_patch(args, "scope");
        if patch.is_empty() {
            anyhow::bail!("没有给要修改的字段（category / project / owner / scope）");
        }
        Ok((patch, warnings))
    }

    /// 批量修改：命中集合与迁移汇总按快照算、立即返回；落库放后台任务。
    /// `memory_ids`（点名）与 `filter_args`（按条件）二选一，由调用方保证。
    #[allow(clippy::too_many_arguments)]
    async fn run_bulk(
        &self,
        tool: &'static str,
        memory_ids: Option<Vec<String>>,
        filter_args: Option<&Value>,
        patch: BulkPatch,
        dry_run: bool,
        caller: &str,
        warnings: Vec<String>,
    ) -> Result<String> {
        let view = self.storage.ensure_snapshot().await?;
        let mut missing: Vec<String> = Vec::new();
        let ids: Vec<String> = match memory_ids {
            Some(ids) => {
                let mut ids = ids;
                ids.sort();
                ids.dedup();
                let present: HashSet<&str> =
                    view.rows.iter().map(|r| r.memory.id.as_str()).collect();
                let (found, absent): (Vec<String>, Vec<String>) =
                    ids.into_iter().partition(|id| present.contains(id.as_str()));
                missing = absent;
                found
            }
            None => {
                let owned = FilterOwned::from_args(filter_args.unwrap_or(&Value::Null));
                let filter = owned.filter(None);
                let mut ids: Vec<String> = view
                    .rows
                    .iter()
                    .filter(|r| filter.matches(&r.memory))
                    .map(|r| r.memory.id.clone())
                    .collect();
                ids.sort();
                ids
            }
        };

        // 分类迁移汇总：从各旧分类挪多少条
        let mut move_counts: HashMap<String, usize> = HashMap::new();
        if let Some(target) = &patch.category {
            let wanted: HashSet<&str> = ids.iter().map(String::as_str).collect();
            for r in view.rows.iter().filter(|r| wanted.contains(r.memory.id.as_str())) {
                if r.memory.category != *target {
                    *move_counts.entry(r.memory.category.clone()).or_insert(0) += 1;
                }
            }
        }
        let mut move_counts: Vec<(String, usize)> = move_counts.into_iter().collect();
        move_counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let moves: Vec<Value> = move_counts
            .into_iter()
            .map(|(from, count)| json!({"from": from, "to": patch.category, "count": count}))
            .collect();
        let changes = patch_changes_json(&patch);
        let matched = ids.len();

        if dry_run {
            return Ok(json!({
                "tool": tool,
                "dry_run": true,
                "matched": matched,
                "missing": missing,
                "moves": moves,
                "changes": changes,
                "sample_ids": ids.iter().take(20).collect::<Vec<_>>(),
                "warnings": warnings,
            })
            .to_string());
        }
        if ids.is_empty() {
            return Ok(json!({
                "tool": tool,
                "job_id": Value::Null,
                "status": "done",
                "matched": 0,
                "missing": missing,
                "moves": moves,
                "changes": changes,
                "note": "没有命中任何记忆，未做修改",
            })
            .to_string());
        }

        let job = Job {
            job_id: uuid::Uuid::new_v4().to_string(),
            tool: tool.to_string(),
            status: "running".to_string(),
            matched,
            moves: moves.clone(),
            outcome: None,
            error: None,
            source: format!("{tool} via {caller}"),
            created_at: chrono::Utc::now().to_rfc3339(),
            finished_at: None,
        };
        let job_id = job.job_id.clone();
        let source = job.source.clone();
        self.jobs.lock().unwrap().insert(job);

        // 落库在后台：一次事务改完，结果写回任务状态（任务用自己的副本，响应还要用 job_id）
        let storage = Arc::clone(&self.storage);
        let jobs = Arc::clone(&self.jobs);
        let task_job_id = job_id.clone();
        let task_source = source.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let result =
                tokio::task::spawn_blocking(move || storage.bulk_update(&ids, &patch, &task_source)).await;
            let (status, outcome, error) = match result {
                Ok(Ok(outcome)) => ("done", Some(outcome), None),
                Ok(Err(e)) => ("failed", None, Some(e.to_string())),
                Err(e) => ("failed", None, Some(format!("任务异常退出: {}", e))),
            };
            if status == "done" {
                tracing::info!(
                    target: "memory::bulk",
                    job_id = %task_job_id,
                    tool = tool,
                    source = %source,
                    outcome = ?outcome,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "bulk update done"
                );
            } else {
                tracing::error!(
                    target: "memory::bulk",
                    job_id = %task_job_id,
                    tool = tool,
                    source = %source,
                    error = ?error,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "bulk update failed"
                );
            }
            let finished_at = chrono::Utc::now().to_rfc3339();
            jobs.lock().unwrap().finish(&task_job_id, move |j| {
                j.status = status.to_string();
                j.outcome = outcome;
                j.error = error;
                j.finished_at = Some(finished_at);
            });
        });

        let mut resp = json!({
            "tool": tool,
            "job_id": job_id,
            "status": "running",
            "matched": matched,
            "moves": moves,
            "changes": changes,
            "note": "后台执行中，用 get_job_status 查最终结果",
        });
        if !warnings.is_empty() {
            resp["warnings"] = json!(warnings);
        }
        Ok(resp.to_string())
    }

    async fn handle_get_job_status(&self, args: &Value) -> Result<String> {
        let store = self.jobs.lock().unwrap();
        match text_arg(args, "job_id") {
            Some(job_id) => match store.map.get(job_id) {
                Some(job) => Ok(serde_json::to_string_pretty(job)?),
                None => anyhow::bail!(
                    "没有这个任务：{}（只保留最近 {} 个，服务重启即清）",
                    job_id,
                    JOB_KEEP
                ),
            },
            None => Ok(json!({
                "jobs": store.recent(20),
                "note": "按发起时间倒序；只保留最近 200 个任务，服务重启即清",
            })
            .to_string()),
        }
    }
}

#[cfg(feature = "graph")]
impl MemoryHandler {
    fn graph(&self) -> Result<&GraphDB> {
        self.graph.as_deref().ok_or_else(|| anyhow::anyhow!("Graph not enabled"))
    }

    async fn handle_graph_create_entity(&self, args: &Value) -> Result<String> {
        let label = args["label"].as_str().unwrap_or("");
        let name = args["name"].as_str().unwrap_or("");
        // 属性值统一按字符串存储：数字/布尔转文本，null 丢弃，数组/对象序列化为 JSON
        let props: std::collections::HashMap<String, String> = args["properties"]
            .as_object().map(|o| {
                o.iter().filter_map(|(k, v)| {
                    let s = match v {
                        Value::String(s) => s.clone(),
                        Value::Number(n) => n.to_string(),
                        Value::Bool(b) => b.to_string(),
                        Value::Null => return None,
                        other => other.to_string(),
                    };
                    Some((k.clone(), s))
                }).collect()
            })
            .unwrap_or_default();
        let status = graph::create_entity(self.graph()?, label, name, &props)?;
        tracing::info!(target: "graph::create_entity", label = %label, name = %name, status = %status, "graph entity created");
        Ok(json!({"status": status, "label": label, "name": name}).to_string())
    }

    async fn handle_graph_get_entity(&self, args: &Value) -> Result<String> {
        let label = args["label"].as_str().unwrap_or("");
        let name = args["name"].as_str().unwrap_or("");
        let entity = graph::get_entity(self.graph()?, label, name)?;
        Ok(json!({"found": entity.is_some(), "name": entity}).to_string())
    }

    async fn handle_graph_list_entities(&self, args: &Value) -> Result<String> {
        let label = args["label"].as_str().unwrap_or("");
        let limit = args["limit"].as_u64().unwrap_or(50) as usize;
        let entities = graph::list_entities(self.graph()?, label, limit)?;
        Ok(json!({"entities": entities, "count": entities.len()}).to_string())
    }

    async fn handle_graph_delete_entity(&self, args: &Value) -> Result<String> {
        let label = args["label"].as_str().unwrap_or("");
        let name = args["name"].as_str().unwrap_or("");
        let deleted = graph::delete_entity(self.graph()?, label, name)?;
        if deleted {
            tracing::info!(target: "graph::delete_entity", label = %label, name = %name, "graph entity deleted");
        }
        Ok(json!({"status": if deleted { "deleted" } else { "not_found" }}).to_string())
    }

    async fn handle_graph_create_relation(&self, args: &Value) -> Result<String> {
        let relation = args["relation"].as_str().unwrap_or("");
        let sl = args["source_label"].as_str().unwrap_or("");
        let sn = args["source_name"].as_str().unwrap_or("");
        let tl = args["target_label"].as_str().unwrap_or("");
        let tn = args["target_name"].as_str().unwrap_or("");
        let status = graph::create_relation(self.graph()?, relation, sl, sn, tl, tn)?;
        tracing::info!(target: "graph::create_relation", relation = %relation, source = %format!("{}:{}", sl, sn), target = %format!("{}:{}", tl, tn), status = %status, "graph relation created");
        Ok(json!({"status": status, "relation": relation}).to_string())
    }

    async fn handle_graph_link_memory(&self, args: &Value) -> Result<String> {
        let el = args["entity_label"].as_str().unwrap_or("");
        let en = args["entity_name"].as_str().unwrap_or("");
        let mid = args["memory_id"].as_str().unwrap_or("");
        let cp = args["content_preview"].as_str().unwrap_or("");
        let status = graph::link_memory(self.graph()?, el, en, mid, cp)?;
        tracing::info!(target: "graph::link_memory", entity = %format!("{}:{}", el, en), memory_id = %mid, status = %status, "memory linked to graph entity");
        Ok(json!({"status": status}).to_string())
    }

    async fn handle_graph_get_related_memories(&self, args: &Value) -> Result<String> {
        let label = args["label"].as_str().unwrap_or("");
        let name = args["name"].as_str().unwrap_or("");
        let ids = graph::get_related_memories(self.graph()?, label, name)?;
        Ok(json!({"memory_ids": ids, "count": ids.len()}).to_string())
    }

    async fn handle_graph_query(&self, args: &Value) -> Result<String> {
        let cypher = args["cypher"].as_str().unwrap_or("");
        let (columns, rows) = self.graph()?.query(cypher)?;
        tracing::info!(target: "graph::query", rows = rows.len(), cypher = %cypher.chars().take(100).collect::<String>(), "graph cypher query executed");
        let results: Vec<Value> = rows.iter().map(|row| {
            let mut obj = serde_json::Map::new();
            for (i, val) in row.iter().enumerate() {
                let key = columns.get(i).cloned().unwrap_or_else(|| format!("col{}", i));
                obj.insert(key, kuzu_value_to_json(val));
            }
            Value::Object(obj)
        }).collect();
        Ok(json!({"results": results, "count": results.len()}).to_string())
    }

    async fn handle_graph_aggregate(&self, args: &Value) -> Result<String> {
        let label = args["label"].as_str().unwrap_or("");
        let group_by = args["group_by"].as_str().unwrap_or("");
        let groups = graph::aggregate_by_property(self.graph()?, label, group_by)?;
        let result: Vec<_> = groups.iter().map(|(k, c)| json!({"key": k, "count": c})).collect();
        Ok(json!({"groups": result, "count": result.len()}).to_string())
    }

    async fn handle_graph_stats(&self, _args: &Value) -> Result<String> {
        let stats = graph::count_entities(self.graph()?)?;
        Ok(serde_json::to_string_pretty(&stats)?)
    }

    async fn handle_graph_checkpoint(&self, _args: &Value) -> Result<String> {
        self.graph()?.checkpoint()?;
        tracing::info!(target: "graph::checkpoint", "graph checkpoint completed");
        Ok(json!({"status": "checkpoint_completed"}).to_string())
    }
}

#[cfg(feature = "graph")]
fn kuzu_value_to_json(v: &kuzu::Value) -> Value {
    match v {
        kuzu::Value::Null(_) => Value::Null,
        kuzu::Value::Bool(b) => Value::Bool(*b),
        kuzu::Value::Int64(i) => Value::from(*i),
        kuzu::Value::Int32(i) => Value::from(*i),
        kuzu::Value::Int16(i) => Value::from(*i),
        kuzu::Value::UInt64(i) => Value::from(*i),
        kuzu::Value::UInt32(i) => Value::from(*i),
        kuzu::Value::Double(f) => json!(*f),
        kuzu::Value::Float(f) => json!(*f),
        kuzu::Value::String(s) => Value::String(s.clone()),
        kuzu::Value::List(_, l) => Value::Array(l.iter().map(kuzu_value_to_json).collect()),
        _ => Value::String(format!("{:?}", v)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embedding::{EmbeddingClient, Protocol};
    use std::time::Duration;

    /// 带临时库的 handler；离开作用域时删掉库文件。不嵌入（伪嵌入在内存里算），不起任何服务
    struct TestHandler {
        handler: MemoryHandler,
        path: std::path::PathBuf,
    }

    impl Drop for TestHandler {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{}", self.path.display(), suffix));
            }
        }
    }

    fn test_handler() -> TestHandler {
        let path = std::env::temp_dir().join(format!("am-server-test-{}.db", uuid::Uuid::new_v4()));
        let storage = Arc::new(SQLiteStorage::open(&path, 8).unwrap());
        TestHandler {
            handler: MemoryHandler::new(storage, None, None, Default::default(), SharedJobs::default()),
            path,
        }
    }

    /// 直接写库（绕过工具层的分类归一），用来造历史分类数据
    fn seed(t: &TestHandler, content: &str, namespace: &str, category: &str) -> String {
        let mem = Memory::new(content.to_string(), namespace.to_string(), category.to_string());
        let id = mem.id.clone();
        let emb = crate::embedding::pseudo_embedding(content, 8);
        t.handler.storage.store(&mem, Some(&emb)).unwrap();
        id
    }

    async fn parse(out: Result<String>) -> Value {
        serde_json::from_str(&out.unwrap()).unwrap()
    }

    async fn wait_job(handler: &MemoryHandler, job_id: &str) -> Value {
        for _ in 0..500 {
            let v = parse(handler.handle_get_job_status(&json!({"job_id": job_id})).await).await;
            if v["status"] != "running" {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("批量任务没有结束: {job_id}");
    }

    #[tokio::test]
    async fn search_memory_falls_back_to_literal_when_embedding_fails() {
        let t = test_handler();
        let mem = Memory::new(
            "食堂刷卡服务器 192.168.25.11:80 前端".to_string(),
            "ops".to_string(),
            "fact".to_string(),
        );
        let emb = crate::embedding::pseudo_embedding(&mem.content, 8);
        t.handler.storage.store(&mem, Some(&emb)).unwrap();

        // 指向必然拒绝连接的端口：embed 失败应降级为字面检索，而不是把整个查询报错
        let client = Arc::new(EmbeddingClient::new(
            Protocol::OpenAi,
            "http://127.0.0.1:1".to_string(),
            "test-model".to_string(),
            None,
            8,
        ));
        let handler = MemoryHandler::new(
            Arc::clone(&t.handler.storage),
            None,
            Some(client),
            Default::default(),
            SharedJobs::default(),
        );
        let out = handler
            .handle_search_memory(&json!({"query": "192.168.25.11", "top_k": 5}))
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&out).unwrap();
        let arr = v.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["match"], "literal");
        assert_eq!(arr[0]["id"], mem.id);
    }

    #[tokio::test]
    async fn store_memory_normalizes_category_and_keeps_ownership() {
        let t = test_handler();
        let h = &t.handler;

        // 不认识的分类 → uncategorized + warning；tags 去空白；归属字段落库
        let v = parse(h
            .handle_store_memory(&json!({
                "content": "食堂刷卡服务器 192.168.25.11",
                "category": "fact",
                "tags": [" 食堂 ", ""],
                "project": "appoint",
            }))
            .await)
        .await;
        assert_eq!(v["category"], "uncategorized");
        assert_eq!(v["warnings"].as_array().unwrap().len(), 1);
        let stored = parse(h.handle_get_memory(&json!({"memory_id": v["memory_id"]})).await).await;
        assert_eq!(stored["category"], "uncategorized");
        assert_eq!(stored["project"], "appoint");
        assert_eq!(stored["tags"], json!(["食堂"]));
        assert_eq!(stored["topics"], json!(["食堂"]));

        // 别名 → 归入标准分类 + warning
        let v = parse(h
            .handle_store_memory(&json!({"content": "补一台交换机", "category": "运维待办"}))
            .await)
        .await;
        assert_eq!(v["category"], "todo");
        assert!(v["warnings"][0].as_str().unwrap().contains("运维待办"));

        // 标准分类（大小写不敏感）→ 原样落库，没有 warnings
        let v = parse(h
            .handle_store_memory(&json!({"content": "档案", "category": "Project"}))
            .await)
        .await;
        assert_eq!(v["category"], "project");
        assert!(v.get("warnings").is_none());

        // 没传 → uncategorized + warning
        let v = parse(h.handle_store_memory(&json!({"content": "没分类"})).await).await;
        assert_eq!(v["category"], "uncategorized");
        assert!(v["warnings"][0].as_str().unwrap().contains("未传 category"));
    }

    #[tokio::test]
    async fn list_memories_returns_full_metadata_and_namespace_distribution() {
        let t = test_handler();
        let h = &t.handler;
        let long = "长".repeat(500);
        h.handle_store_memory(&json!({"content": "带标签的一条", "namespace": "alpha", "category": "todo", "tags": ["x"], "project": "p1"}))
            .await
            .unwrap();
        h.handle_store_memory(&json!({"content": long, "namespace": "alpha", "category": "project"}))
            .await
            .unwrap();
        h.handle_store_memory(&json!({"content": "beta 的一条", "namespace": "beta", "category": "asset"}))
            .await
            .unwrap();

        // 不带 namespace = 全部命名空间
        let v = parse(h.handle_list_memories(&json!({})).await).await;
        assert_eq!(v["total"], 3);
        assert_eq!(v["by_namespace"], json!({"alpha": 2, "beta": 1}));
        assert!(v["namespace"].is_null());
        let first = &v["memories"][0];
        assert_eq!(first["namespace"], "beta");
        for key in ["id", "namespace", "category", "tags", "summary", "project", "owner", "scope",
                    "importance", "created_at", "updated_at", "content_truncated", "content_chars"] {
            assert!(first.get(key).is_some(), "列表缺少字段 {key}");
        }
        assert_eq!(first["content_truncated"], false);
        let long_item = v["memories"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["content_chars"] == 500)
            .unwrap();
        assert_eq!(long_item["content_truncated"], true);
        assert_eq!(long_item["content"].as_str().unwrap().chars().count(), PREVIEW_CHARS);

        // 组合过滤：命名空间 + 标签；total 是命中数，namespace_total 是该命名空间总数
        let v = parse(h.handle_list_memories(&json!({"namespace": "alpha", "tag": "X"})).await).await;
        assert_eq!(v["total"], 1);
        assert_eq!(v["namespace_total"], 2);
        assert_eq!(v["memories"][0]["tags"], json!(["x"]));
        assert_eq!(v["memories"][0]["project"], "p1");

        // 多分类、时间界
        let v = parse(h.handle_list_memories(&json!({"categories": ["asset", "todo"]})).await).await;
        assert_eq!(v["total"], 2);
        let v = parse(h.handle_list_memories(&json!({"updated_after": "2999-01-01"})).await).await;
        assert_eq!(v["total"], 0);
    }

    #[tokio::test]
    async fn update_memory_accepts_category_tags_and_ownership() {
        let t = test_handler();
        let h = &t.handler;
        let v = parse(h
            .handle_store_memory(&json!({"content": "档案", "category": "project", "tags": ["a"], "project": "p1"}))
            .await)
        .await;
        let id = v["memory_id"].as_str().unwrap();

        let v = parse(h
            .handle_update_memory(
                &json!({"memory_id": id, "category": "Deployment", "tags": ["b", "c"], "project": "", "owner": "ops-team"}),
                "tester",
            )
            .await)
        .await;
        assert_eq!(v["status"], "updated");
        assert_eq!(v["category"], "change");
        assert_eq!(v["warnings"].as_array().unwrap().len(), 1);

        let m = parse(h.handle_get_memory(&json!({"memory_id": id})).await).await;
        assert_eq!(m["category"], "change");
        assert_eq!(m["tags"], json!(["b", "c"]));
        assert!(m["project"].is_null(), "空串应清空归属");
        assert_eq!(m["owner"], "ops-team");
        assert_eq!(m["content"], "档案", "没传 content 不应改动正文");

        // 一个字段都不给 → 报错
        assert!(h.handle_update_memory(&json!({"memory_id": id}), "tester").await.is_err());
    }

    #[tokio::test]
    async fn merge_category_and_bulk_update_run_as_background_jobs() {
        let t = test_handler();
        let h = &t.handler;
        let a = seed(&t, "A", "ns1", "运维待办");
        let b = seed(&t, "B", "ns1", "运维待办");
        let c = seed(&t, "C", "ns2", "运维待办");
        let d = seed(&t, "D", "ns1", "project");
        let category_of = |id: &str| h.storage.find_in_snapshot(id).unwrap().category;

        // 预演：只算不改；namespace 只圈 ns1
        let v = parse(h
            .handle_merge_category(
                &json!({"source": "运维待办", "target": "todo", "namespace": "ns1", "dry_run": true}),
                "tester",
            )
            .await)
        .await;
        assert_eq!(v["dry_run"], true);
        assert_eq!(v["matched"], 2);
        assert_eq!(v["moves"], json!([{"from": "运维待办", "to": "todo", "count": 2}]));
        assert_eq!(category_of(&a), "运维待办");

        // 执行：立即返回 job_id，后台落库
        let v = parse(h
            .handle_merge_category(&json!({"source": "运维待办", "target": "todo", "namespace": "ns1"}), "tester")
            .await)
        .await;
        assert_eq!(v["status"], "running");
        let job = wait_job(h, v["job_id"].as_str().unwrap()).await;
        assert_eq!(job["status"], "done");
        assert_eq!(job["outcome"]["updated"], 2);
        assert_eq!(job["outcome"]["category_changed"], 2);
        assert_eq!(job["source"], "merge_category via tester");
        assert_eq!(category_of(&a), "todo");
        assert_eq!(category_of(&b), "todo");
        assert_eq!(category_of(&c), "运维待办", "ns2 不在本次合并范围");
        assert_eq!(category_of(&d), "project");

        // 按条件批量改分类 + 归属
        let v = parse(h
            .handle_bulk_update_memory(
                &json!({"filter": {"category": "运维待办"}, "category": "security", "project": "sec"}),
                "tester",
            )
            .await)
        .await;
        let job = wait_job(h, v["job_id"].as_str().unwrap()).await;
        assert_eq!(job["outcome"]["updated"], 1);
        let c_now = h.storage.find_in_snapshot(&c).unwrap();
        assert_eq!(c_now.category, "security");
        assert_eq!(c_now.project.as_deref(), Some("sec"));

        // 点名 ID：库里没有的进 missing
        let v = parse(h
            .handle_bulk_update_memory(
                &json!({"memory_ids": [d, "00000000-0000-0000-0000-000000000000"], "category": "asset", "dry_run": true}),
                "tester",
            )
            .await)
        .await;
        assert_eq!(v["matched"], 1);
        assert_eq!(v["missing"].as_array().unwrap().len(), 1);
        assert_eq!(category_of(&d), "project", "预演不改数据");

        // 目标分类不标准 → 直接拒绝，不落成 uncategorized
        let err = h
            .handle_bulk_update_memory(&json!({"memory_ids": [d], "category": "fact"}), "tester")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("不是标准分类"), "{err}");
        let err = h
            .handle_merge_category(&json!({"source": "project", "target": "project"}), "tester")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("相同"), "{err}");

        // 任务列表与分类体检
        let jobs = parse(h.handle_get_job_status(&json!({})).await).await;
        assert_eq!(jobs["jobs"].as_array().unwrap().len(), 2);
        let cats = parse(h.handle_list_categories(&json!({})).await).await;
        let count_of = |name: &str| {
            cats["standard"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["category"] == name)
                .unwrap()["count"]
                .clone()
        };
        assert_eq!(count_of("todo"), 2);
        assert_eq!(count_of("security"), 1);
        // d 自始至终是 project：预演和被拒绝的请求都不改数据
        assert_eq!(count_of("project"), 1);
        assert_eq!(count_of("asset"), 0);
        assert_eq!(cats["non_standard_categories"], 0, "历史分类已全部归并");
        assert_eq!(cats["recent_changes"].as_array().unwrap().len(), 3);
        assert!(cats["recent_changes"][0]["source"].as_str().unwrap().contains("via tester"));
        assert_eq!(cats["recent_changes"][0]["new_category"], "security");

        // 审计落了库：重新打开同一个库也查得到
        let audited: i64 = t.handler.storage
            .count_category_audit()
            .unwrap();
        assert_eq!(audited, 3);
    }

    /// HTTP 模式下每个会话各有一个 handler：任务表必须经 Arc 共享，
    /// 否则入队和查询落在不同会话，`get_job_status` 永远查不到
    #[tokio::test]
    async fn job_started_in_one_handler_is_visible_in_another() {
        let t = test_handler();
        let d = seed(&t, "D", "ns1", "project");
        let other_session = MemoryHandler::new(
            Arc::clone(&t.handler.storage),
            None,
            None,
            Default::default(),
            Arc::clone(&t.handler.jobs),
        );
        let v = parse(t
            .handler
            .handle_bulk_update_memory(&json!({"memory_ids": [d], "category": "asset"}), "tester")
            .await)
        .await;
        let job = wait_job(&other_session, v["job_id"].as_str().unwrap()).await;
        assert_eq!(job["status"], "done");
        assert_eq!(job["outcome"]["updated"], 1);
    }

    #[tokio::test]
    async fn get_memory_stats_counts_namespaces_from_snapshot() {
        let t = test_handler();
        let h = &t.handler;
        seed(&t, "A", "alpha", "todo");
        seed(&t, "B", "alpha", "project");
        seed(&t, "C", "beta", "asset");

        let all = parse(h.handle_get_stats(&json!({})).await).await;
        assert_eq!(all["total_memories"], 3);
        assert_eq!(all["by_namespace"], json!({"alpha": 2, "beta": 1}));
        assert_eq!(all["with_ownership"], 0);
        assert_eq!(all["vector_count"], 3);
        assert_eq!(all["snapshot"]["loaded"], true);

        let one = parse(h.handle_get_stats(&json!({"namespace": "beta"})).await).await;
        assert_eq!(one["total_memories"], 1);
        assert_eq!(one["all_namespaces_total"], 3);
        assert_eq!(one["by_namespace"], json!({"beta": 1}));
    }

    #[test]
    fn caller_from_meta_reads_client_and_workspace() {
        assert_eq!(caller_from_meta(None), "unknown");
        let meta = json!({
            "io.modelcontextprotocol/clientInfo": {"name": "zcode", "version": "1.0"},
            "com.zcode/request-context": {"workspace_path": "E:/work/huimei-his"},
        });
        assert_eq!(caller_from_meta(Some(&meta)), "zcode@huimei-his");
        // Windows 写法的路径在 Linux 上也要能取出目录名
        let meta = json!({"com.zcode/request-context": {"workspace_path": "E:\\work\\huimei-his\\"}});
        assert_eq!(caller_from_meta(Some(&meta)), "huimei-his");
        let meta = json!({"io.modelcontextprotocol/clientInfo": {"name": "astudio"}});
        assert_eq!(caller_from_meta(Some(&meta)), "astudio");
    }

    /// 2026-12-23 的事故形态：某个属性的 schema 不是对象（当时 store_memory 的归属字段被写成了
    /// `["project", {…}]`），校验严格的服务商（DeepSeek）拒掉了整个请求，那个会话的工具全用不了。
    /// 每个工具的 inputSchema 都必须是结构合法的 JSON Schema。
    #[test]
    fn every_tool_input_schema_is_a_valid_json_schema() {
        const TYPES: [&str; 7] = ["null", "boolean", "object", "array", "number", "integer", "string"];

        fn assert_schema(node: &Value, path: &str) {
            match node {
                Value::Bool(_) => {}
                Value::Object(o) => match o.get("type") {
                    None => {}
                    Some(Value::String(t)) => assert!(TYPES.contains(&t.as_str()), "{path}: type {t}"),
                    Some(Value::Array(ts)) => {
                        for t in ts {
                            assert!(
                                t.as_str().is_some_and(|t| TYPES.contains(&t)),
                                "{path}: type 数组里有 {t}"
                            );
                        }
                    }
                    Some(other) => panic!("{path}: type 必须是字符串或数组，实际是 {other}"),
                },
                other => panic!("{path}: schema 必须是对象或布尔，实际是 {other}"),
            }
            let Value::Object(o) = node else { return };
            match o.get("properties") {
                None | Some(Value::Null) => {}
                Some(Value::Object(props)) => {
                    for (key, v) in props {
                        assert!(
                            v.is_object() || v.is_boolean(),
                            "{path}.properties[{key}] 必须是 schema 对象，实际是 {v}"
                        );
                        assert_schema(v, &format!("{path}.properties[{key}]"));
                    }
                }
                Some(other) => panic!("{path}.properties 必须是对象，实际是 {other}"),
            }
            if let Some(items) = o.get("items") {
                assert!(items.is_object() || items.is_boolean(), "{path}.items 必须是 schema：{items}");
                assert_schema(items, &format!("{path}.items"));
            }
            if let Some(Value::Array(required)) = o.get("required") {
                let props = o.get("properties").and_then(Value::as_object);
                for r in required {
                    let name = r.as_str().unwrap_or_else(|| panic!("{path}: required 里不是字符串：{r}"));
                    assert!(props.is_some_and(|p| p.contains_key(name)), "{path}: required 里的 {name} 不在 properties 里");
                }
            }
        }

        let tools = test_handler().handler.tool_list();
        assert_eq!(tools.len(), 12, "记忆工具 12 个");
        for tool in &tools {
            let schema = Value::Object((*tool.input_schema).clone());
            assert_eq!(schema["type"], "object", "{}", tool.name);
            assert_schema(&schema, &tool.name);
        }
    }
}