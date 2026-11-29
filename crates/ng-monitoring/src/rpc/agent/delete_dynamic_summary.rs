//! `agent.delete_dynamic_summary` RPC 实现。
//!
//! 按条件删除动态摘要监控数据，逻辑与 `delete_dynamic` 一致，
//! 仅操作表和权限类型不同。

use crate::query::QueryCondition;
use crate::rpc::agent::AgentRpcImpl;
use crate::rpc::agent::delete_common::{
    apply_resolved_conditions, extract_limit_and_last, resolve_conditions, scopes_from_conditions,
};
use jsonrpsee::core::RpcResult;
use ng_core::error::NodegetError;
use ng_core::permission::data_structure::{DynamicMonitoringSummary, Permission};
use ng_core::permission::permission_checker::require_permission_checker;
use ng_core::permission::token_auth::TokenOrAuth;
use ng_db::entity::dynamic_monitoring_summary;
use ng_infra::server::RpcHelper;
use ng_infra::server::to_rpc_error;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
use serde_json::value::RawValue;
use tracing::{debug, error, warn};

/// 删除动态摘要监控数据。
///
/// - `token` — 身份认证凭据
/// - `conditions` — 查询条件列表
/// - 返回值 — `{"success": true, "deleted": N, "condition_count": M}`
///
/// 内部步骤：
/// 1. 解析 Token 并验证 `DynamicMonitoringSummary::Delete` 权限
/// 2. 解析条件中的 `Limit`/`Last` 标记和 `ResolvedCondition`
/// 3. 若有 Limit/Last：先查询 ID 列表，再按 ID 批量删除
/// 4. 否则：直接按条件构建 `delete_many` 并执行
#[allow(clippy::too_many_lines)]
pub async fn delete_dynamic_summary(
    token: String,
    conditions: Vec<QueryCondition>,
) -> RpcResult<Box<RawValue>> {
    let process_logic = async {
        let token_or_auth = TokenOrAuth::from_full_token(&token)
            .map_err(|e| NodegetError::ParseError(format!("Failed to parse token: {e}")))?;
        debug!(target: "monitoring", conditions_count = conditions.len(), "delete_dynamic_summary: request received");

        let scopes = scopes_from_conditions(&conditions);
        let checker = require_permission_checker()?;
        let is_allowed = checker
            .check_token_limit(
                &token_or_auth,
                &scopes,
                &[Permission::DynamicMonitoringSummary(
                    DynamicMonitoringSummary::Delete,
                )],
            )
            .await?;

        if !is_allowed {
            warn!(target: "monitoring", "权限拒绝: 缺少 DynamicMonitoringSummary Delete 权限");
            return Err(NodegetError::PermissionDenied(
                "Permission Denied: Missing DynamicMonitoringSummary Delete permission".to_owned(),
            )
            .into());
        }
        debug!(target: "monitoring", "delete_dynamic_summary: permission check passed");

        let db = AgentRpcImpl::get_db()?;
        let (limit_count, is_last) = extract_limit_and_last(&conditions);
        let resolved_conditions = resolve_conditions(&conditions).await?;

        debug!(target: "monitoring", ?limit_count, is_last, "delete_dynamic_summary: executing delete");

        let rows_affected = if is_last || limit_count.is_some() {
            let query = apply_resolved_conditions::<dynamic_monitoring_summary::Entity, _>(
                dynamic_monitoring_summary::Entity::find(),
                &resolved_conditions,
                dynamic_monitoring_summary::Column::UuidId,
                dynamic_monitoring_summary::Column::Timestamp,
                dynamic_monitoring_summary::Column::StorageTime,
            );

            let limit = if is_last { 1 } else { limit_count.unwrap_or(0) };
            let ids: Vec<i64> = query
                .select_only()
                .column(dynamic_monitoring_summary::Column::Id)
                .order_by_desc(dynamic_monitoring_summary::Column::Timestamp)
                .limit(limit)
                .into_tuple()
                .all(db)
                .await
                .map_err(|e| {
                    error!(target: "monitoring", error = %e, "Database query error");
                    NodegetError::DatabaseError(format!("Database query error: {e}"))
                })?;

            debug!(target: "monitoring", ids_count = ids.len(), limit, is_last, "Dynamic summary delete fetched IDs for limit/last path");

            if ids.is_empty() {
                0
            } else {
                // 同步在外层 DELETE 附带时间与 uuid_id 过滤条件，使 TimescaleDB 能裁剪无关 chunk
                apply_resolved_conditions::<dynamic_monitoring_summary::Entity, _>(
                    dynamic_monitoring_summary::Entity::delete_many()
                        .filter(dynamic_monitoring_summary::Column::Id.is_in(ids)),
                    &resolved_conditions,
                    dynamic_monitoring_summary::Column::UuidId,
                    dynamic_monitoring_summary::Column::Timestamp,
                    dynamic_monitoring_summary::Column::StorageTime,
                )
                .exec(db)
                .await
                .map_err(|e| {
                    error!(target: "monitoring", error = %e, "Database delete error");
                    NodegetError::DatabaseError(format!("Database delete error: {e}"))
                })?
                .rows_affected
            }
        } else {
            let query = apply_resolved_conditions::<dynamic_monitoring_summary::Entity, _>(
                dynamic_monitoring_summary::Entity::delete_many(),
                &resolved_conditions,
                dynamic_monitoring_summary::Column::UuidId,
                dynamic_monitoring_summary::Column::Timestamp,
                dynamic_monitoring_summary::Column::StorageTime,
            );
            query
                .exec(db)
                .await
                .map_err(|e| {
                    error!(target: "monitoring", error = %e, "Database delete error");
                    NodegetError::DatabaseError(format!("Database delete error: {e}"))
                })?
                .rows_affected
        };

        debug!(target: "monitoring", rows_affected = rows_affected, conditions = conditions.len(), "Dynamic monitoring summary delete completed");

        serde_json::value::to_raw_value(&serde_json::json!({
            "success": true,
            "deleted": rows_affected,
            "condition_count": conditions.len()
        }))
        .map_err(|e| NodegetError::SerializationError(e.to_string()).into())
    };

    match process_logic.await {
        Ok(result) => Ok(result),
        Err(e) => Err(to_rpc_error(&e)),
    }
}
