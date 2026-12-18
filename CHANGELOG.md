# 修改记录（agent-memory-rs）

## 2026-12-17 — 检索常驻内存：宿主机内存压力下 search_memory 不再读盘

### 现象

另一 agent 会话报告 `search_memory` 连续超时（>29s），`store_memory` / `get_memory` 正常，
初步判断「语义检索后端慢」。取 24 小时服务端日志：`search_memory` 3 次全部 ≥30s
（最慢 total=200.9s，其中 db=175.9s），`search_text` 3 次全部 ≥3s（均值 32s）。

### 根因

- **不存在「语义检索后端」**：日志 `embed_ms=0`，生产没配 embedding（`pseudo-bigram@1536`）。
- 时间全耗在读盘：104 整机内存 15.9G 已用 14.5G、swap 用 17G、page cache 仅剩 781M，
  数据库页几乎不在缓存里，读一遍 18MB 向量要 60~200s（宿主机空闲时 1.1s）。
- 12-07 版快照是「写入即作废 + 5 分钟 TTL」，等于几乎每个会话的首次检索都要重读全库；
  加载时还占着主连接锁，并发检索和写入一起排队。`search_text` 走 SQL LIKE，同样读盘。
- 实测对照（修复前同一实例）：`search_memory` ① >180s 超时、② 104.6s（排在①后面等锁）、
  ③④ 0.24s（快照已在内存）。

### 改动

1. **快照常驻内存**：启动后后台预热一次；store / update / delete 增量维护快照，不再整体作废。
2. **外部进程直写可检测**：用主连接的 `PRAGMA data_version` 探测（同连接提交不改变该值），
   发现后后台单飞重载，期间照常用旧快照；读取窗口内发生过写入则本轮作废重读，不丢更新。
3. **检索路径零读盘**：`search_memory` / `search_text` 都在内存快照上算，`search_text` 不再走
   SQL LIKE；加载走独立只读连接，不占主连接（重载期间 get / store / list 照常）。
4. **有界等待**：尚无快照（刚启动）时检索等待首次加载，上限 300s 后报错；加载失败 5s 后重试。
5. **`get_memory_stats` 计数走内存快照**：它是健康检查工具，自己却要 SQL 全表扫描
   （实测 16.5s）；快照未就绪时退回 SQL，两条路数字一致（有单测）。
6. **可诊断**：search 日志增加 `snapshot_rows` / `wait_ms` / `literal_ms`；
   `get_memory_stats` 增加 `snapshot{loaded,rows,age_s,reloading,reload_needed}`。
7. **部署**：容器加 `--memory 512m --memory-swap 512m`，禁止该容器使用 swap，
   保证快照留在物理内存里。

### 验证

`cargo test --lib` 11 项通过，其中三项是这次设计的前提，均实测成立：
`PRAGMA data_version` 对同连接提交不变、对外部直写会变；**周期性 PASSIVE checkpoint 不会**
被误判为外部直写（TRUNCATE 会，所以它只能留在退出路径，已用断言钉住）；加载窗口内的写入
不会丢（本轮作废重读）。

部署后（12-18，镜像 `b907d53f0a90`；当时 104 宿主机 swap 仍占 19.7G）经本机代理实测，
与修复前同一调用序列对比：

| 调用 | 修复前（12-07 版） | 修复后 |
|---|---|---|
| `get_memory_stats` | 16.49s | 0.09s |
| `search_text` | 0.98s / 1.06s | 0.02s / 0.03s |
| `search_memory` 第 1 次 | >180s（客户端超时） | 0.04s |
| `search_memory` 第 2 次 | 104.58s | 0.02s |
| `search_memory` 第 3、4 次 | 0.24s / 0.23s | 0.03s |

- 600 次检索（`search_memory` / `search_text` 各 300）前后，服务进程 `/proc/<pid>/io` 的
  `rchar` 与 `read_bytes` **一字节未变**、`majflt` 不变——检索路径确实不读盘，与 page cache
  冷热无关。耗时：`search_memory` 中位 30.6ms / p95 44.2ms / 最大 63.6ms；
  `search_text` 中位 16.3ms / 最大 51.5ms。
- 启动预热 125ms 读入 3534 行（部署前先顺序读一遍库文件，0.8s）；容器 cgroup
  `swap_usage=0`、内存占用 44MB。
- 写入后 42ms 即可检索到（不重载）；期间其他 agent 的写入把快照从 3534 增量推到 3535，无重载。
- 外部直写（`sqlite3` 直接删一行命名空间登记）：下一次检索 0.04s 立即返回，
  后台 1.3s 完成重载，期间没有请求被挡住。

## 2026-12-07 — 检索提速：字面检索 + 内存快照 + WAL checkpoint 解耦

### 现象

2026-12-07 00:44–00:49 两次 `search_memory`（查 `192.168.25.11`）分别耗时 73s / 231s；
同一实例平时全库检索 0.09–0.16s，无法稳定复现。

### 根因

- 生产容器自 2026-11-01 05:09 起未重启，但检索代码与主干一致：每次查询都要读全部
  2975 条向量 BLOB（约 18MB）做全表余弦；周期性 `wal_checkpoint(TRUNCATE)` 又和读请求
  共用同一把连接锁——整机 I/O 抖动时检索会被落盘/换页拖成分钟级。
- 没有字面检索：IP、UUID 这类字面量只能靠伪嵌入/bigram 相似度碰运气，真正命中的记录
  进不了 top-k（实测 top10 相似度仅 0.22–0.24，全是无关记录）。
- embedding 客户端超时只包住「拿到响应头」，读 body 不受超时约束。

### 改动

1. 新增 MCP 工具 `search_text`：大小写不敏感子串检索（正文+摘要），绑定参数 + LIKE 转义，
   返回 `match_count`/`snippet`。IP/UUID/主机名/错误码走这里，毫秒级。
2. `search_memory`：字面命中始终前置（`match=literal`）；嵌入失败降级为字面检索而不是报错；
   空查询仍返回最新；结果新增 `match` 字段；日志新增 `mode`/`embed_ms`/`db_ms`/`total_ms`。
3. 检索快照：全量「记忆+向量」加载进内存（TTL 300s，写入/删除立即失效），
   检索不再每次读 18MB BLOB。
4. WAL checkpoint 改用独立连接 + 周期性 PASSIVE，退出时 TRUNCATE；连接设 `busy_timeout=5s`。
5. 修 embedding 超时：覆盖「响应头 + 读完 body」全过程，超时信息带毫秒数。
6. `get_memory_stats` 增加 `vector_count` / `embedding_space` / `embedding`（provider/model/dim/base_url）。

### 验证

`cargo test --lib` 5 项通过（LIKE 转义、中文/emoji snippet、字面检索排序过滤、
快照随写入/删除失效、嵌入失败降级）。部署后经代理：`search_text {"query":"192.168.25.11"}`
毫秒级返回 3 条；`search_memory` 重复查询命中内存快照 < 100ms。

## 2026-09-21 — 图谱 label 自由扩展 + graph_create_entity 写入故障修复

### 故障一：graph_create_entity 带"最简属性"报 Cypher write failed

根因：节点表列结构在 `init_schema` 写死，`CREATE (n:Label {...})` 带任何
未预定义的属性键即被 Kùzu 拒绝（如 System 传 `{foo:'bar'}`）。

### 故障二（连带发现，更严重）：主键列等值匹配静默失配

实测（kuzu 0.11.3 MSVC 构建）：`MATCH (n:Label {name:'x'})` 与
`WHERE n.name='x'` 走哈希索引路径，**查不到已存在的节点**（全表扫描正常、
非主键列等值正常）。后果：get_entity 永远 not_found、create_entity 幂等
检查失效（重复创建报错）、create_relation/link_memory 幂等检查失效
（静默重复建边）、get_related_memories 恒空。`MemoryRef.memory_id`
恰好能命中属例外表现，掩盖了问题。

### 修复

1. **label 白名单 → 标识符校验**：`validate_label` 改为 `[A-Za-z_][A-Za-z0-9_]*`
   检查（保留 Cypher 注入防线），任意新 label 可扩展。`NODE_LABELS` 降级为
   "预设清单"（仅 init_schema 建表 + SHOW_TABLES 失败时兜底）。
2. **表结构按需供给**：`ensure_node_table`——预设外 label 首次写入自动
   `CREATE NODE TABLE (name STRING, created_at STRING, PK name)`；已有表
   缺属性键时 `ALTER TABLE ADD <key> STRING`（属性值统一按字符串存）。
   新增内部专用 `raw_query`（CALL 系统表函数不走 MATCH 门禁）。
3. **主键等值统一走 `(col + '') = 'value'`**（`pk_eq` 辅助函数）：强制表达式
   求值绕开失配的索引路径。get/create/delete/relation/link/related 全部
   8 处等值查询改写。升级 kuzu 修复后可整体还原。
4. **关系按需供给**：`create_relation` 预设三元组外自动
   `CREATE REL TABLE IF NOT EXISTS <REL> (FROM s TO t)`（预设关系名端点
   固定不可重定义）；`link_memory`/`get_related_memories` 对预设外 label
   自动用 `{LABEL}_MEMORY` 关系。
5. **杂项**：`graph_stats` 动态枚举全部节点表（`CALL SHOW_TABLES() RETURN *`，
   注意必须带括号）；`execute` 错误带上 Kùzu 底层原因；工具 handler 属性值
   支持数字/布尔（转字符串），null 丢弃；`MemoryRef` 对工具保留。
   历史遗留影响说明：修复前的 graph_linked 计数与重复建边防重不可靠，
   升级后同 (源,关系,目标) 重复边不再增长（存量重复边如需清理可
   `graph_query` 排查后手工处理）。

### 验证（19/19 全通过）

新 label 创建/幂等、预设 label 新属性键（原故障场景）、CJK/ASCII 实体
get、MemoryRef 保留、注入 label 与非法标识符拒绝、store 自动入图、
动态 label link/关联查询、全新动态关系 + 幂等、端点冲突报错、stats 含
动态 label、delete、search 回归。

## 2026-09-19 — 修复 discover 生命周期 tools/list 被 Zod 拒收（ttlMs/cacheScope 缺失）

### 现象

ZCode 2026-07-28 discover 生命周期的会话挂载失败：`initialize`/请求本身正常，
`tools/list` 返回被客户端 Zod schema 整单拒收（`Invalid result for tools/list`），
错误 path 为 `ttlMs`（expected number, received undefined）与 `cacheScope`
（expected "public"|"private"）。四个工作区会话同样失败；走 initialize
老生命周期的其他 agent 客户端不受影响。

### 根因

SEP-2549：协议 2026-07-28 起，分页列表结果（tools/list 等）的 `ttlMs`、
`cacheScope` 为**必填**字段。rmcp `paginated_result!` 宏里两者是
`Option` + `skip_serializing_if`，服务端构造时设 `None` → 字段整体缺失；
新协议客户端严格校验必填 → 拒收。老协议 schema 无此字段（passthrough 容忍）→ 无感。

### 修复

1. `src/server.rs`：`list_tools` / `list_resources` / `list_resource_templates`
   补 `ttl_ms: Some(300_000)`、`cache_scope: Some(CacheScope::Private)`。
2. `vendor/rmcp`（延续已有补丁）：`strip_result_type_for_legacy_peer` 扩展为
   对老协议 peer 同时剥掉列表结果的 `ttlMs`/`cacheScope`（这两个字段仅在
   2026-07-28+ 定义）——老协议响应与修复前逐字节一致，其他 agent 零影响。

### 验证（HTTP 实测双路径）

- discover 生命周期（`_meta` 内联 2026-07-28 + `MCP-Protocol-Version`/
  `MCP-Method` 头）：tools/list 返回 `ttlMs:300000, cacheScope:"private",
  resultType:"complete"`，严格校验 PASS；resources/list 同；tools/call 冒烟通过。
- 老协议（initialize 2025-06-18）：tools/list 顶层仅 `tools` 键，无新增字段 PASS。

## 2026-09-18 — Embedding 自动检测与真实向量接入

### 背景

语义检索此前用"字符 bigram 哈希伪嵌入"（`pseudo_embedding`）凑合：本质是表面字符
重合度，不懂同义改写。config 里的 `embedding.provider/base_url/model` 字段一直是摆设。

### 实现

1. **新增 `src/embedding.rs`**
   - OpenAI 兼容 `/v1/embeddings` 客户端（hyper-util legacy client，仅 http；
     依赖树刻意不带 TLS 栈，本地服务场景够用，云端走本地反代）
   - 启动时并发探测本地服务：LM Studio:1234 / Ollama:11434 / vLLM:8000 /
     Xinference:9997 / llama.cpp:8080，`EMBEDDING_BASE_URL` 环境变量可指定
   - 模型挑选偏好 WeMM > 含 embed 字样 > bge/gte/e5；探测时试算真实维度
     并回填 `embedding.*` 配置
2. **向量空间一致性**（`kv_meta.embedding_space`）
   - 空间标识 `openai:<model>@<dim>` / `pseudo-bigram@<dim>`，启动时比对，
     变化即自动重嵌全部存量记忆（分批 500 条），避免新旧向量混用导致相似度失真
3. **接线**：`MemoryHandler` 增加 `embedding` 字段；store/search/update 三处
   调用点统一走 `embed_text`（服务器在线时真实嵌入，离线时伪嵌入；真实嵌入
   调用失败直接报错而非静默回退，防止污染向量空间）

### 验证

三阶段实测（Windows + mock OpenAI 兼容服务器 @1234）：未检测到→伪嵌入回退；
mock 在线→自动检测命中 `WeMM-Embedding-2B@64` + 存量重嵌 + 读写走真实向量；
mock 下线→自动回退并重嵌回伪嵌入空间。

## 2026-09-18 — Windows 构建适配

- `scripts/build.ps1` 加 UTF-8 BOM（修复 PowerShell 5.1 中文解析失败），
  自动补齐 VS 自带 cmake/ninja 到 PATH；README 记录 debug+graph 的 4GiB rlib 限制
- 实测 VS2019 BuildTools + rustc 1.93 可完成 release+graph 编译（19min）

## 2026-09-08（晚）— 修复 ZCode MCP 挂载失败（未提交）

### 背景

重启 ZCode 后 agent-memory 无法挂载，日志（`~/.zcode/cli/log/`）显示两类失败：
1. ZCode 为每个会话各拉起一个服务进程，多个进程同时打开 `graph.kuzu` 触发 Kùzu 文件锁冲突；
2. ZCode 0.16.5 的 stdio 客户端走 MCP 2026-07-28 discover 生命周期（无 initialize 握手、
   `_meta` 内联协商版本），要求 `tools/list` 结果必须含 `resultType`，而服务器响应里没有，
   连接被拒绝（`Invalid result for tools/list: missing required resultType`）。

### 修复

1. **vendor rmcp 并打补丁**
   - 将 rmcp 3.2.0 源码复制到 `vendor/rmcp`，`Cargo.toml` 增加
     `[patch.crates-io] rmcp = { path = "vendor/rmcp" }`
   - 补丁位置：`vendor/rmcp/src/handler/server.rs` 的 `sep_2322_supported`。
     原逻辑只看 peer 信息里的协商版本，discover 模式下 peer 信息缺失导致
     `resultType` 被误剥；补丁在 peer 缺失时回退到请求 `_meta` 的内联协议版本判断。
   - **升级 rmcp 时需重新评估此补丁**（若官方已修复可移除 vendor 目录与 patch 段）。

2. **服务器 Result 构造补上 resultType**
   - `src/server.rs`：`list_tools` / `list_resources` / `list_resource_templates`
     三处 `result_type: None` → `Some(ResultType::COMPLETE)`。
   - 旧版协议对端仍会被 rmcp 的 `strip_result_type_for_legacy_peer` 自动剥掉，
     新旧两条路径均符合规范。

3. **Kùzu 并发锁：图谱操作队列化**
   - `src/graph.rs` 重构 `GraphDB`：
     - `open()` 只记录路径与参数、建目录，**不再常驻打开 Kùzu**，启动永不因锁冲突失败；
     - 每个图谱操作（`execute` / `query` / `checkpoint`）经 `with_session` 队列化执行：
       进程内 `Mutex` → `graph.kuzu.lock` 文件 flock（跨进程，30s 超时、100ms 轮询）→
       临时开库 → 执行 → 写操作后追加 `CHECKPOINT` → 关库放锁；
     - 进程空闲期间不持有 Kùzu，多进程/多会话可共存，图谱操作跨进程排队。
   - 新增依赖：`fs2 = "0.4"`（文件锁）。
   - 代价：每个图谱操作重新打开一次 Kùzu（毫秒级），换取多进程安全。

### 验证

- 3 个进程并发 `graph_create_entity` 全部成功（此前必现锁冲突崩溃），测试数据已清理；
- discover 路径（`_meta` 内联 2026-07-28）`tools/list` 返回 `resultType=complete` + 18 个工具；
- legacy 路径（initialize 2025-11-25）`tools/list` 正确不含 `resultType`；
- 中文语义搜索、`graph_stats`、写后 CHECKPOINT 落盘均正常。

## 2026-09-08（早）— 此前未提交改动

- `src/graph.rs`：新增 `escape_key`（反引号包裹属性键），修复中文/特殊字符键名
  生成非法 Cypher 的 bug。
- 新增跨平台构建脚本 `scripts/build.sh`（macOS/Linux）与 `scripts/build.ps1`（Windows，
  MSVC + VS Build Tools 2022）。
- 图谱功能（`System —OWNED_BY→ Company`）、`graph_query` 只读拦截、中文搜索召回、
  跨进程持久化已实测通过。
