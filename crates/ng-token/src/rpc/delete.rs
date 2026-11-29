//! `token_delete` RPC 方法实现。
//!
//! 删除指定令牌，仅超级令牌可调用。超级令牌自身不可被删除。

use jsonrpsee::core::RpcResult;
use ng_core::error::NodegetError;
use ng_core::permission::token_auth::TokenOrAuth;
use ng_db::entity::token as token_entity;
use ng_infra::server::to_rpc_error;
use sea_orm::{ColumnTrait, DeleteResult, EntityTrait, QueryFilter};
use serde_json::value::RawValue;
use tracing::{debug, warn};

use crate::cache::TokenCache;
use crate::rpc::utils::{extract_target_identifier, find_target_token};
use crate::super_token::check_super_token;

/// 按 token_key 从数据库删除令牌（排除 ID=1 的超级令牌）。
///
/// - `token_key`：待删除的 token_key
/// - 返回：删除结果（受影响行数）
async fn delete_token_by_key(token_key: String) -> Result<DeleteResult, sea_orm::DbErr> {
    debug!(target: "token", %token_key, "Deleting token by key");
    let Some(db) = ng_db::get_db() else {
        return Err(sea_orm::DbErr::Conn(sea_orm::RuntimeErr::Internal(
            "Database not initialized".to_owned(),
        )));
    };

    let delete_result = token_entity::Entity::delete_many()
        .filter(token_entity::Column::Id.ne(1))
        .filter(token_entity::Column::TokenKey.eq(&token_key))
        .exec(db)
        .await?;

    if delete_result.rows_affected > 0 {
        debug!(target: "token", %token_key, rows_affected = delete_result.rows_affected, "Token deleted by key");
        if let Err(e) = TokenCache::reload().await {
            tracing::error!(target: "token", error = %e, "Failed to reload token cache after delete_by_key");
        }
    } else {
        debug!(target: "token", %token_key, "No token found to delete by key");
    }

    Ok(delete_result)
}

/// 按 username 从数据库删除令牌（排除 ID=1 的超级令牌）。
///
/// - `username`：待删除令牌关联的用户名
/// - 返回：删除结果（受影响行数）
async fn delete_token_by_username(username: String) -> Result<DeleteResult, sea_orm::DbErr> {
    debug!(target: "token", %username, "Deleting token by username");
    let Some(db) = ng_db::get_db() else {
        return Err(sea_orm::DbErr::Conn(sea_orm::RuntimeErr::Internal(
            "Database not initialized".to_owned(),
        )));
    };

    let delete_result = token_entity::Entity::delete_many()
        .filter(token_entity::Column::Id.ne(1))
        .filter(token_entity::Column::Username.eq(&username))
        .exec(db)
        .await?;

    if delete_result.rows_affected > 0 {
        debug!(target: "token", %username, rows_affected = delete_result.rows_affected, "Token deleted by username");
        if let Err(e) = TokenCache::reload().await {
            tracing::error!(target: "token", error = %e, "Failed to reload token cache after delete_by_username");
        }
    } else {
        debug!(target: "token", %username, "No token found to delete by username");
    }

    Ok(delete_result)
}

/// 删除指定令牌（仅超级令牌可调用）。
///
/// - `token`：超级令牌凭据（用于鉴权）
/// - `target_token`：待删除令牌的 token_key 或 username
/// - 返回：成功时为 `{"message":"...","rows_affected":N,"matched_by":"token_key|username"}`
/// - 错误：鉴权失败、目标为超级令牌、目标不存在
///
/// 内部步骤：
/// 1. 验证调用者为超级令牌
/// 2. 校验 target_token 非空
/// 3. 检查目标不是超级令牌自身（防止误删）
/// 4. 优先按 token_key 删除，若未命中则按 username 删除
/// 5. 刷新 TokenCache
pub async fn delete(token: String, target_token: String) -> RpcResult<Box<RawValue>> {
    let process_logic = async {
        let redacted_target = extract_target_identifier(&target_token).to_owned();
        debug!(target: "token", target_token = %redacted_target, "processing token delete request");
        let token_or_auth = TokenOrAuth::from_full_token(&token)
            .map_err(|e| NodegetError::ParseError(format!("Failed to parse token: {e}")))?;

        let is_super_token = check_super_token(&token_or_auth)
            .await
            .map_err(|e| NodegetError::PermissionDenied(format!("{e}")))?;

        if !is_super_token {
            warn!(target: "token", "non-supertoken attempted to delete token");
            return Err(NodegetError::PermissionDenied(
                "Only SuperToken can delete tokens".to_owned(),
            )
            .into());
        }

        debug!(target: "token", target_token = %redacted_target, "Super token verified, proceeding with delete");

        if target_token.trim().is_empty() {
            return Err(
                NodegetError::InvalidInput("target_token cannot be empty".to_string()).into(),
            );
        }

        // 先按完整标识符精确查找（支持 `[agent]:<uuid>`），未命中再回退切分后的标识符（支持 `key:secret`）
        let model = find_target_token(&target_token).await?;
        if model.id == 1 {
            warn!(target: "token", "attempted to delete the super token");
            return Err(
                NodegetError::PermissionDenied("SuperToken cannot be deleted".to_owned()).into(),
            );
        }

        let matched_by_key = model.token_key == target_token || model.token_key == redacted_target;
        let display_target = if matched_by_key {
            model.token_key.clone()
        } else {
            model
                .username
                .clone()
                .unwrap_or_else(|| model.token_key.clone())
        };

        let (delete_result, matched_by) = if matched_by_key {
            (
                delete_token_by_key(model.token_key)
                    .await
                    .map_err(|e| NodegetError::DatabaseError(e.to_string()))?,
                "token_key",
            )
        } else {
            let username = model
                .username
                .ok_or_else(|| NodegetError::NotFound("Target token has no username".to_owned()))?;
            (
                delete_token_by_username(username)
                    .await
                    .map_err(|e| NodegetError::DatabaseError(e.to_string()))?,
                "username",
            )
        };

        debug!(
            target: "token",
            target = %display_target,
            matched_by,
            "Token deleted successfully"
        );
        let raw = serde_json::value::to_raw_value(&serde_json::json!({
            "message": format!("Token {display_target} deleted successfully by SuperToken"),
            "rows_affected": delete_result.rows_affected,
            "matched_by": matched_by
        }))
        .map_err(NodegetError::from)?;

        Ok(raw)
    };

    // 统一错误转换：anyhow → NodegetError → JSON-RPC ErrorObject
    match process_logic.await {
        Ok(result) => Ok(result),
        Err(e) => Err(to_rpc_error(&e)),
    }
}
