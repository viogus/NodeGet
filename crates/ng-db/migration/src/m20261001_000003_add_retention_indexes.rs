use sea_orm_migration::prelude::*;

/// 补充服务端保留期清理（`ng_task::retention`）所需的单列时间索引。
///
/// 背景：
/// 1. `task` 此前仅有 `(uuid, created_at)` 联合索引，缺少以 `created_at` 为前导列的索引，
///    导致清理器的历史行探测（`created_at IS NULL`）与孤儿清理（`created_at < cutoff AND NOT EXISTS ...`）
///    在稳态下退化为全表扫描。
/// 2. `js_result` 此前仅有 `(js_worker_name, start_time DESC)` 联合索引，全局保留期清理
///    （`start_time < cutoff`）无法使用前导列不一致的索引，同样退化为每小时全表扫描。
#[derive(DeriveMigrationName)]
pub struct Migration;

pub const INDEX_TASK_CREATED_AT: &str = "idx-task-created-at";
pub const INDEX_JS_RESULT_START_TIME: &str = "idx-js_result-start-time";

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let conn = manager.get_connection();
        conn.execute_unprepared(&format!(
            r#"CREATE INDEX IF NOT EXISTS "{INDEX_TASK_CREATED_AT}" ON "task" ("created_at")"#
        ))
        .await?;
        conn.execute_unprepared(&format!(
            r#"CREATE INDEX IF NOT EXISTS "{INDEX_JS_RESULT_START_TIME}" ON "js_result" ("start_time" DESC)"#
        ))
        .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let conn = manager.get_connection();
        conn.execute_unprepared(&format!(
            r#"DROP INDEX IF EXISTS "{INDEX_JS_RESULT_START_TIME}""#
        ))
        .await?;
        conn.execute_unprepared(&format!(
            r#"DROP INDEX IF EXISTS "{INDEX_TASK_CREATED_AT}""#
        ))
        .await?;
        Ok(())
    }
}
