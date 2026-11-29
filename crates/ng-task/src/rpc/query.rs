//! `task_query` RPC 方法：按条件查询任务记录

use super::escape_like_pattern;
use crate::types::query::{TaskDataQuery, TaskQueryCondition};
use futures_util::StreamExt;
use jsonrpsee::core::RpcResult;
use ng_core::error::NodegetError;
use ng_core::permission::data_structure::{Permission, Scope, Task};
use ng_core::permission::token_auth::TokenOrAuth;
use ng_core::utils::{DEFAULT_RESULT_QUERY_LIMIT, MAX_QUERY_LIMIT};
use ng_db::entity::task;
use ng_db::rpc::RpcHelper;
use sea_orm::sea_query::{Alias, BinOper, Expr, LikeExpr};
use sea_orm::{
    ColumnTrait, Condition, DbBackend, EntityTrait, ExprTrait, Order, QueryFilter, QueryOrder,
    QuerySelect,
};
use serde_json::value::RawValue;
use tracing::{debug, error};

/// 任务类型白名单：必须与 `TaskEventType::task_name()`（types/mod.rs）逐项对齐，
/// 供 `task_query` 与 `task_delete` 共享校验和默认权限展开。
pub(crate) const ALL_TASK_TYPES: [&str; 12] = [
    "ping",
    "tcp_ping",
    "http_ping",
    "http_request",
    "web_shell",
    "execute",
    "read_config",
    "edit_config",
    "ip",
    "version",
    "dns",
    "self_update",
];

/// 构建 SQLite 下匹配顶层 `TaskEventType` 变体名的过滤条件。
///
/// `TaskEventType` 在 serde JSON 序列化下仅有两种顶层形态：
/// - 单元变体（如 `Ip`、`Version`、`ReadConfig`）：`"\"ip\""`
/// - 带负载变体（如 `Ping(...)`、`HttpRequest(...)`）：`"{\"ping\":{...}}"`
///
/// 只匹配这两种顶层形态，既修复单元变体（无冒号）漏查问题，也防止 `HttpRequest.headers`
/// 等嵌套字段包含同名键（如 `"ping"`）造成跨任务类型误匹配。
pub(crate) fn sqlite_task_type_condition(type_key: &str) -> Condition {
    let cast_text = Expr::col(task::Column::TaskEventType).cast_as(Alias::new("text"));
    let escaped_key = escape_like_pattern(type_key);
    let object_prefix = LikeExpr::new(format!("{{\"{escaped_key}\":%")).escape('\\');
    Condition::any()
        .add(cast_text.clone().eq(format!("\"{type_key}\"")))
        .add(cast_text.like(object_prefix))
}

/// 按条件查询任务记录，流式序列化返回
///
/// - `token` — 身份令牌，需拥有对应任务类型的 `Task::Read` 权限
/// - `task_data_query` — 查询条件，包含条件列表
///
/// 返回任务记录 JSON 数组。默认限制 1000 条，使用 `Limit` 条件可调整。
/// 无 `Last`/`Limit` 条件时按时间正序；有则按时间倒序取最新记录。
///
/// 内部步骤：
/// 1. 解析 Token，收集查询条件中的 UUID 构建 scope，确定需要的 Read 权限
/// 2. 检查权限：无 UUID 条件时使用 Global scope
/// 3. 构建查询语句，处理各条件类型
/// 4. 设置排序和 limit（`Last` 取 1 条倒序，`Limit` 取指定条数倒序，默认 1000 条正序）
/// 5. 使用流式查询逐条序列化，减少内存占用
/// 6. 对每条记录做字段转换：`id` → `task_id`，`task_event_type`/`task_event_result` 反序列化
pub async fn query(token: String, task_data_query: TaskDataQuery) -> RpcResult<Box<RawValue>> {
    let process_logic = async {
        debug!(target: "task", condition_count = task_data_query.condition.len(), "processing task query request");
        let token_or_auth = TokenOrAuth::from_full_token(&token)
            .map_err(|e| NodegetError::ParseError(format!("Failed to parse token: {e}")))?;

        let mut scopes = Vec::new();
        let mut has_uuid_condition = false;
        for cond in &task_data_query.condition {
            if let TaskQueryCondition::Uuid(uuid) = cond {
                scopes.push(Scope::AgentUuid(*uuid));
                has_uuid_condition = true;
            }
        }
        if !has_uuid_condition {
            scopes.push(Scope::Global);
        }

        let mut requested_types = Vec::new();
        for cond in &task_data_query.condition {
            if let TaskQueryCondition::Type(t) = cond {
                if !ALL_TASK_TYPES.contains(&t.as_str()) {
                    return Err(
                        NodegetError::InvalidInput(format!("Unknown task type: {t}")).into(),
                    );
                }
                requested_types.push(t.clone());
            }
        }

        let permissions: Vec<Permission> = if requested_types.is_empty() {
            ALL_TASK_TYPES
                .iter()
                .map(|t| Permission::Task(Task::Read((*t).to_string())))
                .collect()
        } else {
            requested_types
                .into_iter()
                .map(|t| Permission::Task(Task::Read(t)))
                .collect()
        };

        let provider = ng_core::permission::permission_checker::get_permission_checker()
            .ok_or_else(|| {
                NodegetError::ConfigNotFound("PermissionChecker not initialized".to_owned())
            })?;

        let is_allowed = provider
            .check_token_limit(&token_or_auth, &scopes, &permissions)
            .await?;

        if !is_allowed {
            return Err(NodegetError::PermissionDenied(
                "Permission Denied: Insufficient permissions to read requested task types"
                    .to_owned(),
            )
            .into());
        }
        debug!(target: "task", condition_count = task_data_query.condition.len(), "Task query permission check passed");

        let db = crate::rpc::TaskRpcImpl::get_db()?;

        let mut query = task::Entity::find().select_only();

        query = query
            .column(task::Column::Id)
            .column(task::Column::Uuid)
            .column(task::Column::CronSource)
            .column(task::Column::Timestamp)
            .column(task::Column::Success)
            .column(task::Column::ErrorMessage)
            .column(task::Column::TaskEventType)
            .column(task::Column::TaskEventResult);

        let mut is_last = false;
        let mut limit_count: Option<u64> = None;

        for cond in task_data_query.condition {
            match cond {
                TaskQueryCondition::TaskId(id) => {
                    query = query.filter(task::Column::Id.eq(id.cast_signed()));
                }

                TaskQueryCondition::Uuid(uuid) => {
                    query = query.filter(task::Column::Uuid.eq(uuid));
                }
                TaskQueryCondition::TimestampFromTo(start, end) => {
                    query = query.filter(
                        task::Column::Timestamp
                            .gte(start)
                            .and(task::Column::Timestamp.lte(end)),
                    );
                }
                TaskQueryCondition::TimestampFrom(start) => {
                    query = query.filter(task::Column::Timestamp.gte(start));
                }
                TaskQueryCondition::TimestampTo(end) => {
                    query = query.filter(task::Column::Timestamp.lte(end));
                }
                TaskQueryCondition::IsSuccess => {
                    query = query.filter(task::Column::Success.eq(true));
                }
                TaskQueryCondition::IsFailure => {
                    query = query.filter(task::Column::Success.eq(false));
                }
                TaskQueryCondition::IsRunning => {
                    query = query.filter(task::Column::Success.is_null());
                }
                TaskQueryCondition::Type(type_key) => {
                    if db.get_database_backend() == DbBackend::Postgres {
                        // PostgreSQL 使用 JSONB 操作符，无需转义
                        query = query.filter(
                            Expr::col(task::Column::TaskEventType)
                                .binary(BinOper::Custom("?"), type_key),
                        );
                    } else {
                        query = query.filter(sqlite_task_type_condition(&type_key));
                    }
                }
                TaskQueryCondition::CronSource(cron_source) => {
                    query = query.filter(task::Column::CronSource.eq(cron_source));
                }

                TaskQueryCondition::Limit(n) => {
                    // 钳制上限，避免 `n*500` 预分配回绕 / DB 物化海量行导致 OOM。
                    // 与 crontab_result/js_result 的 MAX_QUERY_LIMIT=10000 对齐。
                    limit_count = Some(std::cmp::min(n, MAX_QUERY_LIMIT));
                }

                TaskQueryCondition::Last => {
                    is_last = true;
                }
            }
        }

        // 默认查询上限 1000 条，客户端需要更多时须显式指定 `Limit` 条件
        if is_last {
            query = query
                .order_by(task::Column::Timestamp, Order::Desc)
                .order_by(task::Column::Id, Order::Desc)
                .limit(1);
        } else if let Some(l) = limit_count {
            query = query
                .order_by(task::Column::Timestamp, Order::Desc)
                .order_by(task::Column::Id, Order::Desc)
                .limit(l);
        } else {
            query = query
                .order_by(task::Column::Timestamp, Order::Asc)
                .order_by(task::Column::Id, Order::Asc)
                .limit(DEFAULT_RESULT_QUERY_LIMIT);
        }

        let mut stream = query.into_json().stream(db).await.map_err(|e| {
            error!(target: "task", error = %e, "Database query error");
            NodegetError::DatabaseError(format!("Database query error: {e}"))
        })?;

        let capacity = limit_count
            .unwrap_or(DEFAULT_RESULT_QUERY_LIMIT)
            .saturating_mul(500) as usize;
        let mut output_buffer: Vec<u8> = Vec::with_capacity(capacity);

        output_buffer.push(b'[');
        let mut first = true;
        let mut result_count: usize = 0;

        while let Some(item_res) = stream.next().await {
            match item_res {
                Ok(mut v) => {
                    result_count += 1;
                    if let Some(obj) = v.as_object_mut() {
                        ng_core::utils::server_json::rename_key(obj, "id", "task_id");
                        ng_core::utils::server_json::try_parse_json_field(obj, "task_event_type");
                        ng_core::utils::server_json::try_parse_json_field(obj, "task_event_result");
                    }

                    if first {
                        first = false;
                    } else {
                        output_buffer.push(b',');
                    }

                    if let Err(e) = serde_json::to_writer(&mut output_buffer, &v) {
                        error!(target: "task", error = %e, "Serialization failed");
                        return Err(NodegetError::SerializationError(format!(
                            "Serialization failed: {e}"
                        ))
                        .into());
                    }
                }
                Err(e) => {
                    error!(target: "task", error = %e, "Stream read error");
                    return Err(
                        NodegetError::DatabaseError(format!("Stream read error: {e}")).into(),
                    );
                }
            }
        }

        output_buffer.push(b']');

        debug!(target: "task", result_count, "Task query completed");

        let json_string = String::from_utf8(output_buffer).map_err(|e| {
            error!(target: "task", error = %e, "UTF8 conversion error");
            NodegetError::SerializationError("UTF8 conversion error".to_owned())
        })?;

        let raw_value = RawValue::from_string(json_string).map_err(|e| {
            error!(target: "task", error = %e, "RawValue creation error");
            NodegetError::SerializationError("RawValue creation error".to_owned())
        })?;

        Ok(raw_value)
    };

    match process_logic.await {
        Ok(result) => Ok(result),
        Err(e) => {
            let raw = ng_core::utils::error_message::anyhow_error_to_raw(&e).unwrap_or_else(|_| {
                RawValue::from_string(
                    r#"{"error_id":999,"error_message":"Internal error"}"#.to_owned(),
                )
                .unwrap_or_else(|_| RawValue::from_string("null".to_owned()).unwrap())
            });
            let nodeget_err = ng_core::error::anyhow_to_nodeget_error(&e);
            let json_str = raw.get();
            Err(jsonrpsee::types::ErrorObject::owned(
                nodeget_err.error_code() as i32,
                format!("{nodeget_err}"),
                Some(json_str),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ALL_TASK_TYPES, sqlite_task_type_condition};
    use crate::types::{HttpRequestTask, TaskEventType};
    use ng_db::entity::task;
    use sea_orm::{
        ActiveValue, ConnectionTrait, Database, EntityTrait, QueryFilter, QueryOrder, Set,
    };
    use std::collections::BTreeMap;
    use uuid::Uuid;

    #[tokio::test]
    async fn sqlite_task_type_condition_matches_unit_and_object_variants_without_nested_leaks() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared(
            "CREATE TABLE task (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                uuid TEXT NOT NULL,
                token TEXT NOT NULL,
                cron_source TEXT NULL,
                timestamp INTEGER NULL,
                success BOOLEAN NULL,
                error_message TEXT NULL,
                task_event_type TEXT NOT NULL,
                task_event_result TEXT NULL,
                created_at INTEGER NULL
            );",
        )
        .await
        .unwrap();

        let agent = Uuid::new_v4();
        let mut headers = BTreeMap::new();
        headers.insert("ping".to_owned(), "nested-header-must-not-match".to_owned());

        let samples = [
            TaskEventType::Ip,
            TaskEventType::Version,
            TaskEventType::Ping("1.1.1.1".to_owned()),
            TaskEventType::HttpRequest(HttpRequestTask {
                url: url::Url::parse("https://example.com").unwrap(),
                method: "GET".to_owned(),
                headers,
                body: None,
                body_base64: None,
                ip: None,
            }),
        ];

        for evt in samples {
            task::Entity::insert(task::ActiveModel {
                id: ActiveValue::default(),
                uuid: Set(agent),
                token: Set("tok".to_owned()),
                cron_source: Set(None),
                timestamp: Set(Some(1_000)),
                success: Set(Some(true)),
                error_message: Set(None),
                task_event_type: Set(serde_json::to_value(evt).unwrap()),
                task_event_result: Set(None),
                created_at: Set(Some(1_000)),
            })
            .exec(&db)
            .await
            .unwrap();
        }

        let ip_rows = task::Entity::find()
            .filter(sqlite_task_type_condition("ip"))
            .all(&db)
            .await
            .unwrap();
        assert_eq!(ip_rows.len(), 1);

        let version_rows = task::Entity::find()
            .filter(sqlite_task_type_condition("version"))
            .all(&db)
            .await
            .unwrap();
        assert_eq!(version_rows.len(), 1);

        // 只命中真正的 Ping 任务，不命中 headers 里含 `"ping":` 的 HttpRequest 任务
        let ping_rows = task::Entity::find()
            .filter(sqlite_task_type_condition("ping"))
            .order_by_asc(task::Column::Id)
            .all(&db)
            .await
            .unwrap();
        assert_eq!(ping_rows.len(), 1);
        assert_eq!(ping_rows[0].id, 3);

        assert!(ALL_TASK_TYPES.contains(&"version"));
        assert!(!ALL_TASK_TYPES.contains(&"headers"));
    }
}
