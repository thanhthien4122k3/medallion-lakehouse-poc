# Mục 1.6 và 4.2: Jenkins LTS, cấu hình sẵn bằng Configuration as Code (không qua setup wizard).
# Dùng LTS 2.541.3 thay vì 2.4xx như đề cương: plugin hiện hành (workflow-*, cloudbees-folder...)
# yêu cầu core mới (>= 2.528.1), bản 2.4xx không cài được plugin.
#
# Mục 4.2: thêm Docker CLI để các bước lint/test/deploy chạy trong image medallion-test
# (cùng môi trường với Airflow). Docker engine được dùng qua socket gắn vào container.
FROM docker:27.3.1-cli AS dockercli

FROM jenkins/jenkins:2.541.3-lts-jdk17

COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker

ENV JAVA_OPTS="-Djenkins.install.runSetupWizard=false"
ENV CASC_JENKINS_CONFIG=/usr/share/jenkins/casc.yaml

COPY plugins.txt /usr/share/jenkins/ref/plugins.txt
RUN jenkins-plugin-cli --plugin-file /usr/share/jenkins/ref/plugins.txt

COPY casc.yaml /usr/share/jenkins/casc.yaml
