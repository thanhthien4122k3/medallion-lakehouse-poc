# Mục 4.2: deploy thủ công từ máy dev (không qua Jenkins), dùng khi đang phát triển.
# Chạy cùng script ci/deploy.sh như Jenkins, nguồn là thư mục repo hiện tại.
#
#   powershell -File ci/deploy_local.ps1
#
# Lưu ý: cách này bỏ qua lint/test. Luồng chính thức là push lên GitHub để Jenkins chạy.
$ErrorActionPreference = "Stop"
$repo = (Resolve-Path "$PSScriptRoot\..").Path
Push-Location $repo
try {
    # Thêm thời điểm để hai lần deploy từ cùng commit vẫn có phiên bản khác nhau.
    $version = "local-" + (git describe --always --dirty) + "-" + (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
} finally {
    Pop-Location
}
docker run --rm --user 0:0 `
    -v "${repo}:/src:ro" `
    -v "medallion-poc_airflow_dags:/deploy/dags" `
    -v "medallion-poc_airflow_jobs:/deploy/jobs" `
    medallion-test:4.1 bash /src/ci/deploy.sh /src $version
