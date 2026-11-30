"""Cấu hình phân quyền MinIO theo lớp dữ liệu (mục 3.8), dùng chung cho setup và kiểm tra.

Mô hình RBAC: mỗi vai trò là một nhóm MinIO gắn một policy; user được thêm vào nhóm.
"""
BUCKETS = ("landing", "bronze", "silver", "gold")

# Quyền của từng nhóm trên từng bucket: "rw" đọc/ghi, "r" chỉ đọc, không có = không truy cập.
ACCESS = {
    "data-ingestion":   {"landing": "rw", "bronze": "rw"},
    "data-governance":  {"landing": "r", "bronze": "rw", "silver": "r", "gold": "r"},
    "data-engineer":    {"landing": "r", "bronze": "r", "silver": "rw", "gold": "r"},
    "data-scientist":   {"silver": "r"},
    "bi-analyst":       {"gold": "r"},
    "risk-analyst":     {"gold": "r"},
    "data-lead":        {"silver": "r", "gold": "rw"},
    "pipeline-service": {"landing": "rw", "bronze": "rw", "silver": "rw", "gold": "rw"},
}

# User mẫu cho từng nhóm. Mật khẩu lưu trong infra/.env với biến <USER>_SECRET (viết hoa).
USERS = {
    "ingest_user": "data-ingestion",
    "gov_user": "data-governance",
    "de_user": "data-engineer",
    "ds_user": "data-scientist",
    "bi_user": "bi-analyst",
    "risk_user": "risk-analyst",
    "lead_user": "data-lead",
    "pipeline_svc": "pipeline-service",
}

READ_ACTIONS = ["s3:GetBucketLocation", "s3:ListBucket", "s3:GetObject"]
WRITE_ACTIONS = ["s3:PutObject", "s3:DeleteObject", "s3:ListBucketMultipartUploads",
                 "s3:ListMultipartUploadParts", "s3:AbortMultipartUpload"]


def policy_name(group: str) -> str:
    return f"policy-{group}"


def secret_var(user: str) -> str:
    return f"{user.upper()}_SECRET"


def build_policy(group: str) -> dict:
    """Policy IAM (cú pháp S3) cho một nhóm theo bảng ACCESS."""
    statements = []
    for bucket, mode in ACCESS[group].items():
        actions = READ_ACTIONS + (WRITE_ACTIONS if mode == "rw" else [])
        statements.append({
            "Effect": "Allow",
            "Action": actions,
            "Resource": [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"],
        })
    return {"Version": "2012-10-17", "Statement": statements}
