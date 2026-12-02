# Mục 5.1: chạy bench/benchmark.py trong một container riêng trên mạng của stack.
#
#   powershell -File bench/run_benchmark.ps1 -Scales 1M -Modes "local[2]" -Reps 1
#   powershell -File bench/run_benchmark.ps1 -Scales "1M,5M,10M" -Modes "local[2],local[4],local[8],standalone" -Reps 3
#
# - Job chạy là bản đã deploy trong volume airflow_jobs (cùng code Airflow đang dùng),
#   mount chỉ đọc; script benchmark lấy từ repo.
# - Kết quả ghi vào thư mục results/ của repo.
# - Khóa PII và tài khoản pipeline_svc đọc từ infra/.env (không in ra màn hình).
# - Không chạy song song với pipeline Airflow để số đo không bị nhiễu.
param(
    [string]$Scales = "1M",
    [string]$Modes = "local[2]",
    [int]$Reps = 1,
    [string[]]$Extra = @()
)
$ErrorActionPreference = "Stop"
$repo = (Resolve-Path "$PSScriptRoot\..").Path
$envFile = Join-Path $repo "infra\.env"
if (-not (Test-Path $envFile)) { throw "Thiếu infra/.env (khóa PII, tài khoản pipeline_svc)." }

$vars = @{}
foreach ($line in Get-Content $envFile) {
    if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$') { $vars[$Matches[1]] = $Matches[2].Trim() }
}
foreach ($k in "PII_AES_KEY_B64", "PII_HASH_SALT") {
    if (-not $vars[$k]) { throw "infra/.env thiếu $k" }
}
$s3User = if ($vars["PIPELINE_S3_USER"]) { $vars["PIPELINE_S3_USER"] } else { "minioadmin" }
$s3Secret = if ($vars["PIPELINE_S3_SECRET"]) { $vars["PIPELINE_S3_SECRET"] } else { "minioadmin123" }

# Truyền bí mật qua biến môi trường của tiến trình docker (-e TÊN không kèm giá trị),
# để giá trị không xuất hiện trong dòng lệnh.
$env:PII_AES_KEY_B64 = $vars["PII_AES_KEY_B64"]
$env:PII_HASH_SALT = $vars["PII_HASH_SALT"]
$env:S3_ACCESS_KEY = $s3User
$env:S3_SECRET_KEY = $s3Secret

New-Item -ItemType Directory -Force (Join-Path $repo "results") | Out-Null
docker run --rm --name medallion-bench --hostname medallion-bench `
    --network medallion-poc_default `
    -e PII_AES_KEY_B64 -e PII_HASH_SALT -e S3_ACCESS_KEY -e S3_SECRET_KEY `
    -v "medallion-poc_airflow_jobs:/opt/airflow/jobs:ro" `
    -v "${repo}\bench:/bench:ro" `
    -v "${repo}\results:/results" `
    --entrypoint python `
    medallion-airflow:1.3 /bench/benchmark.py --scales $Scales --modes $Modes --reps $Reps `
    --driver-host medallion-bench @Extra
exit $LASTEXITCODE
