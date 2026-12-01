# Mục 4.1: image chạy kiểm thử, dựa trên image Airflow (cùng Java, PySpark, Delta, jar S3A
# với môi trường chạy thật), chỉ thêm công cụ test và lint.
#
# Build:  docker build -t medallion-test:4.1 infra/test
# Chạy :  docker run --rm -v "<repo>:/repo" -w /repo medallion-test:4.1 pytest
FROM medallion-airflow:1.3

RUN pip install --no-cache-dir pytest==8.3.3 flake8==7.1.1

ENV PYTHONDONTWRITEBYTECODE=1
WORKDIR /repo
ENTRYPOINT []
CMD ["pytest", "-q"]
