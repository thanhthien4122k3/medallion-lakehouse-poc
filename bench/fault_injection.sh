#!/usr/bin/env bash
# Mục 5.5: thử lỗi để kiểm tra cơ chế retry của DAG medallion_pipeline.
#
# Kịch bản trong cùng một lần chạy pipeline (bộ 1M):
#   1. Mất kết nối lưu trữ: khi silver_clean đang chạy, dừng container MinIO. Chờ đến khi
#      Airflow đánh dấu lần thử đầu lỗi (up_for_retry) rồi mới bật lại MinIO.
#   2. Tiến trình bị kill: khi gold_nii đang chạy, kill -9 JVM của spark-submit
#      (giống driver Spark bị hệ điều hành giết vì hết RAM).
# Kỳ vọng: cả hai task lỗi ở lần thử 1, Airflow tự chạy lại sau retry_delay (1 phút),
# lần thử 2 thành công, cả run kết thúc success mà không ai can thiệp.
#
# Chạy từ máy host (Git Bash), stack đang bật:
#   bash bench/fault_injection.sh            # mặc định quy mô 1M
#   bash bench/fault_injection.sh 1M 45 20   # quy mô, số giây chờ trước khi dừng MinIO / kill
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: không đổi đường dẫn /opt/... thành đường dẫn Windows

SCALE="${1:-1M}"
MINIO_AFTER="${2:-45}"   # giây silver_clean đã chạy trước khi dừng MinIO
KILL_AFTER="${3:-20}"    # giây gold_nii đã chạy trước khi kill
DAG=medallion_pipeline
SCHED=medallion-airflow-scheduler
MINIO=medallion-minio
RUN_ID="fault_${SCALE}_$(date -u +%Y%m%dT%H%M%SZ)"
BATCH_ID="$RUN_ID"

log() { echo "[$(date -u +%H:%M:%S)] $*"; }
af() { docker exec "$SCHED" airflow "$@" 2>/dev/null; }
state() { af tasks state "$DAG" "$1" "$RUN_ID" | tail -1 | tr -d '\r'; }

wait_state() {  # wait_state <task> <regex trạng thái> <timeout giây>
    local task=$1 want=$2 timeout=$3 s waited=0
    while true; do
        s=$(state "$task")
        if [[ "$s" =~ ^($want)$ ]]; then echo "$s"; return 0; fi
        if (( waited >= timeout )); then log "HẾT GIỜ chờ $task ở trạng thái $want (đang: $s)"; return 1; fi
        sleep 5; waited=$((waited + 5))
    done
}

log "run_id=$RUN_ID scale=$SCALE batch_id=$BATCH_ID"
af dags trigger "$DAG" -r "$RUN_ID" -c "{\"scale\": \"$SCALE\", \"batch_id\": \"$BATCH_ID\"}" >/dev/null
log "đã kích hoạt DAG"

# --- Kịch bản 1: dừng MinIO khi Silver đang chạy -------------------------------------------
wait_state silver_clean running 1800 >/dev/null
log "silver_clean bắt đầu chạy (lần thử 1); chờ ${MINIO_AFTER}s"
sleep "$MINIO_AFTER"
docker stop "$MINIO" >/dev/null
log "FAULT_1 đã dừng MinIO (silver_clean: $(state silver_clean))"
s=$(wait_state silver_clean "up_for_retry|failed" 1800)
log "silver_clean chuyển sang $s"
docker start "$MINIO" >/dev/null
until [[ "$(docker inspect -f '{{.State.Health.Status}}' "$MINIO")" == healthy ]]; do sleep 2; done
log "RECOVER_1 đã bật lại MinIO, MinIO sẵn sàng"
s=$(wait_state silver_clean "success|failed" 3600)
log "silver_clean kết thúc: $s"
[[ "$s" == success ]] || { log "DEMO_FAILED silver_clean không phục hồi"; exit 1; }

# --- Kịch bản 2: kill driver Spark khi Gold đang chạy --------------------------------------
wait_state gold_nii running 900 >/dev/null
log "gold_nii bắt đầu chạy (lần thử 1); chờ ${KILL_AFTER}s"
sleep "$KILL_AFTER"
# Không có pkill trong image: tìm JVM SparkSubmit của gold_nii qua /proc rồi kill -9.
# Mẫu viết dạng gold_nii[.]py để lệnh tìm không tự khớp với chính nó.
killed=$(docker exec "$SCHED" bash -c '
  for p in /proc/[0-9]*; do
    c=$(tr "\0" " " < $p/cmdline 2>/dev/null) || continue
    if [[ "$c" =~ deploy[.]SparkSubmit && "$c" =~ gold_nii[.]py ]]; then kill -9 ${p#/proc/} && echo ${p#/proc/}; fi
  done')
log "FAULT_2 kill -9 JVM spark-submit của gold_nii, pid=${killed:-không tìm thấy}"
s=$(wait_state gold_nii "up_for_retry|failed" 600)
log "gold_nii chuyển sang $s"
s=$(wait_state gold_nii "success|failed" 1800)
log "gold_nii kết thúc: $s"

# "dags state" cần execution_date chứ không nhận run_id, nên lấy trạng thái từ danh sách run.
final=$(af dags list-runs -d "$DAG" -o plain | awk -v r="$RUN_ID" '$2 == r {print $3}' | tr -d '\r')
log "trạng thái run: $final"
log "log từng lần thử trong Airflow:"
docker exec "$SCHED" bash -c "cd /opt/airflow/logs/dag_id=$DAG/run_id=$RUN_ID && ls -1 task_id=*/attempt=*.log"
[[ "$final" == success ]] && log "DEMO_OK run_id=$RUN_ID" || { log "DEMO_FAILED run_id=$RUN_ID"; exit 1; }
