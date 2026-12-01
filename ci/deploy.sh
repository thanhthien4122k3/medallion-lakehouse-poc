#!/usr/bin/env bash
# Mục 4.2: deploy DAG và job Spark vào các volume mà Airflow đọc.
#
# Cách dùng (chạy trong image medallion-test, có gắn volume deploy):
#   bash ci/deploy.sh <thư mục mã nguồn> <phiên bản>
#
# Nguyên tắc để không làm gián đoạn Airflow:
# - Mỗi file được chép vào tên tạm trong cùng thư mục rồi đổi tên (mv là thao tác nguyên tử
#   trên cùng hệ thống file), nên scheduler không bao giờ đọc phải file chép dở.
# - File không đổi nội dung thì bỏ qua, để Airflow không phải nạp lại DAG không cần thiết.
# - File không còn trong mã nguồn thì xóa khỏi nơi deploy.
# - Ghi DEPLOYED_VERSION.txt để biết đang chạy phiên bản nào.
set -euo pipefail

SRC="${1:?Thiếu thư mục mã nguồn}"
VERSION="${2:-unknown}"
DEST_DAGS="${DEST_DAGS:-/deploy/dags}"
DEST_JOBS="${DEST_JOBS:-/deploy/jobs}"
# Chạy bằng root để ghi được vào volume mới tạo (thuộc root), rồi trả quyền sở hữu
# cho user airflow (uid 50000) của container Airflow.
OWNER="${DEPLOY_OWNER:-50000:0}"

own() {
  if [ "$(id -u)" = "0" ]; then chown "$OWNER" "$@"; fi
}

sync_dir() {
  local src="$1" dest="$2" added=0 updated=0 unchanged=0 removed=0
  [ -d "$dest" ] || { echo "Không thấy thư mục đích $dest (chưa gắn volume?)"; exit 1; }
  own "$dest"
  for f in "$src"/*.py; do
    [ -e "$f" ] || continue
    local name target tmp
    name="$(basename "$f")"
    target="$dest/$name"
    if [ -f "$target" ] && cmp -s "$f" "$target"; then
      unchanged=$((unchanged + 1))
      continue
    fi
    tmp="$dest/.${name}.deploy-$$"
    cp "$f" "$tmp"
    chmod 644 "$tmp"
    own "$tmp"
    if [ -f "$target" ]; then updated=$((updated + 1)); else added=$((added + 1)); fi
    mv -f "$tmp" "$target"
  done
  for t in "$dest"/*.py; do
    [ -e "$t" ] || continue
    if [ ! -e "$src/$(basename "$t")" ]; then
      rm -f "$t"
      removed=$((removed + 1))
    fi
  done
  echo "DEPLOY $(basename "$dest"): added=$added updated=$updated unchanged=$unchanged removed=$removed"
}

sync_dir "$SRC/dags" "$DEST_DAGS"
sync_dir "$SRC/jobs" "$DEST_JOBS"

stamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
for dest in "$DEST_DAGS" "$DEST_JOBS"; do
  printf 'version=%s\ndeployed_at=%s\n' "$VERSION" "$stamp" > "$dest/.DEPLOYED_VERSION.tmp"
  own "$dest/.DEPLOYED_VERSION.tmp"
  mv -f "$dest/.DEPLOYED_VERSION.tmp" "$dest/DEPLOYED_VERSION.txt"
done
echo "DEPLOY_OK version=$VERSION at=$stamp"
