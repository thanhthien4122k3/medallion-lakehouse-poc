"""Kiểm thử danh sách bảng cần bảo trì (jobs/delta_maintenance.py)."""
import delta_maintenance as dm


def test_targets_cover_every_layer_once_per_scale():
    targets = dm.maintenance_targets(["1M"])
    paths = [p for p, _ in targets]
    assert len(paths) == len(set(paths))
    assert "s3a://bronze/1M/transaction" in paths and "s3a://silver/1M/quarantine/customer" in paths
    assert "s3a://gold/1M/nii_daily" in paths and paths[-1] == "s3a://gold/audit_log"
    # Bronze chỉ VACUUM (ghi theo batch, không cần gộp tệp); Silver/Gold có OPTIMIZE
    assert dict(targets)["s3a://bronze/1M/customer"] is False
    assert dict(targets)["s3a://silver/1M/transaction"] is True


def test_targets_scale_with_number_of_scales():
    one, three = dm.maintenance_targets(["1M"]), dm.maintenance_targets(["1M", "5M", "10M"])
    assert len(three) - 1 == 3 * (len(one) - 1)  # audit_log dùng chung, chỉ một lần
