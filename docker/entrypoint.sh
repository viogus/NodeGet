#!/bin/sh
set -eu

# 配置文件路径，按优先级：
#   1. NODEGET_CONFIG 显式指定
#   2. /etc/nodeget/config.toml（历史镜像/挂载约定）
#   3. /nodeget/config.toml（本镜像默认，可写层）
# 已存在的配置一律沿用，不再根据环境变量重写——避免「重启把运维手改的配置覆盖掉」。
CONFIG="${NODEGET_CONFIG:-}"
if [ -z "${CONFIG}" ]; then
    if [ -f /etc/nodeget/config.toml ] || { [ -d /etc/nodeget ] && [ -w /etc/nodeget ]; }; then
        CONFIG=/etc/nodeget/config.toml
    else
        CONFIG=/nodeget/config.toml
    fi
fi

# 数值环境变量校验：这些值会被直接写进 TOML，非法值（如 "30d"、空串）会在启动时
# 变成一个难懂的解析错误，这里提前给出明确信息；同时避免把任意字符串注入配置文件。
require_uint() {
    case "${2}" in
        '' | *[!0-9]*)
            echo "[nodeget] ${1} must be a non-negative integer, got '${2}'" >&2
            exit 1
            ;;
    esac
}

require_bool() {
    case "${2}" in
        true | false) ;;
        *)
            echo "[nodeget] ${1} must be 'true' or 'false', got '${2}'" >&2
            exit 1
            ;;
    esac
}

# 转义写入 TOML 基本字符串（"..."）的值，拒绝换行并转义反斜杠与双引号。
toml_escape() {
    case "${1}" in
        *'
'* | *'
'*)
            echo "[nodeget] configuration string must not contain CR/LF characters" >&2
            exit 1
            ;;
    esac
    printf '%s' "${1}" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

if [ ! -f "${CONFIG}" ]; then
    mkdir -p "$(dirname "${CONFIG}")"

    port="${NODEGET_PORT:-2211}"
    require_uint NODEGET_PORT "${port}"
    if [ "${port}" -lt 1 ] || [ "${port}" -gt 65535 ]; then
        echo "[nodeget] NODEGET_PORT must be between 1 and 65535, got '${port}'" >&2
        exit 1
    fi

    raw_server_uuid="${NODEGET_SERVER_UUID:-auto_gen}"
    if [ -z "${raw_server_uuid}" ]; then
        raw_server_uuid="auto_gen"
    fi
    server_uuid="$(toml_escape "${raw_server_uuid}")"

    raw_db_url="${NODEGET_DATABASE_URL:-${DATABASE_URL:-sqlite:///nodeget/nodeget.db?mode=rwc}}"
    db_url="$(toml_escape "${raw_db_url}")"

    cat > "${CONFIG}" <<EOF
ws_listener = "0.0.0.0:${port}"
server_uuid = "${server_uuid}"

[logging]
log_filter = "info"

[database]
database_url = "${db_url}"
EOF

    # TimescaleDB 时序优化（可选）：仅输出显式设置的 NODEGET_TIMESCALE_* 键，
    # 未设置的键交由服务端内置默认值（enabled=true, chunk=6h, compress=12h, retention=0d）兜底，
    # 避免只设 NODEGET_TIMESCALE_RETENTION_DAYS=30 时把默认 6h/12h 意外覆盖成旧版 1d/7d。
    if [ -n "${NODEGET_TIMESCALE_ENABLED:-}" ] \
        || [ -n "${NODEGET_TIMESCALE_CHUNK_INTERVAL_DAYS:-}" ] \
        || [ -n "${NODEGET_TIMESCALE_COMPRESS_AFTER_DAYS:-}" ] \
        || [ -n "${NODEGET_TIMESCALE_RETENTION_DAYS:-}" ] \
        || [ -n "${NODEGET_TIMESCALE_CHUNK_INTERVAL_HOURS:-}" ] \
        || [ -n "${NODEGET_TIMESCALE_COMPRESS_AFTER_HOURS:-}" ]; then
        {
            echo ""
            echo "[database.timescale]"
            if [ -n "${NODEGET_TIMESCALE_ENABLED:-}" ]; then
                require_bool NODEGET_TIMESCALE_ENABLED "${NODEGET_TIMESCALE_ENABLED}"
                echo "enabled = ${NODEGET_TIMESCALE_ENABLED}"
            fi
            if [ -n "${NODEGET_TIMESCALE_CHUNK_INTERVAL_DAYS:-}" ]; then
                require_uint NODEGET_TIMESCALE_CHUNK_INTERVAL_DAYS "${NODEGET_TIMESCALE_CHUNK_INTERVAL_DAYS}"
                echo "chunk_interval_days = ${NODEGET_TIMESCALE_CHUNK_INTERVAL_DAYS}"
            fi
            if [ -n "${NODEGET_TIMESCALE_COMPRESS_AFTER_DAYS:-}" ]; then
                require_uint NODEGET_TIMESCALE_COMPRESS_AFTER_DAYS "${NODEGET_TIMESCALE_COMPRESS_AFTER_DAYS}"
                echo "compress_after_days = ${NODEGET_TIMESCALE_COMPRESS_AFTER_DAYS}"
            fi
            if [ -n "${NODEGET_TIMESCALE_RETENTION_DAYS:-}" ]; then
                require_uint NODEGET_TIMESCALE_RETENTION_DAYS "${NODEGET_TIMESCALE_RETENTION_DAYS}"
                echo "retention_days = ${NODEGET_TIMESCALE_RETENTION_DAYS}"
            fi
            if [ -n "${NODEGET_TIMESCALE_CHUNK_INTERVAL_HOURS:-}" ]; then
                require_uint NODEGET_TIMESCALE_CHUNK_INTERVAL_HOURS "${NODEGET_TIMESCALE_CHUNK_INTERVAL_HOURS}"
                echo "chunk_interval_hours = ${NODEGET_TIMESCALE_CHUNK_INTERVAL_HOURS}"
            fi
            if [ -n "${NODEGET_TIMESCALE_COMPRESS_AFTER_HOURS:-}" ]; then
                require_uint NODEGET_TIMESCALE_COMPRESS_AFTER_HOURS "${NODEGET_TIMESCALE_COMPRESS_AFTER_HOURS}"
                echo "compress_after_hours = ${NODEGET_TIMESCALE_COMPRESS_AFTER_HOURS}"
            fi
        } >> "${CONFIG}"
    fi

    # 数据库保留期清理（fork 功能）：默认 dry-run，必须显式打开才会真删。
    # 保留期本身仍来自 kv 的 database_limit_*，这里只控制「清理器是否执行删除」。
    retention_enabled="${NODEGET_RETENTION_ENABLED:-false}"
    require_bool NODEGET_RETENTION_ENABLED "${retention_enabled}"
    {
        echo ""
        echo "[retention]"
        echo "enabled = ${retention_enabled}"
        if [ -n "${NODEGET_RETENTION_INTERVAL_SECS:-}" ]; then
            require_uint NODEGET_RETENTION_INTERVAL_SECS "${NODEGET_RETENTION_INTERVAL_SECS}"
            echo "interval_secs = ${NODEGET_RETENTION_INTERVAL_SECS}"
        fi
    } >> "${CONFIG}"
fi

if [ "$#" -gt 0 ]; then
    exec nodeget-server "$@"
fi

exec nodeget-server serve -c "${CONFIG}"
