// Mục 4.2: CI/CD cho pipeline Medallion.
//
//   Checkout -> Test image -> Lint -> Unit test -> DAG check -> Deploy
//
// - Các bước chạy trong image medallion-test (dựng từ image Airflow) qua Docker engine của máy,
//   nên cùng phiên bản Python, Java, Spark, Airflow với môi trường chạy thật.
// - Container test dùng chung workspace với Jenkins nhờ --volumes-from.
// - Deploy chỉ chạy khi các bước trước đều đạt; code được chép vào volume mà Airflow đọc.
// - Job được kích hoạt bằng poll SCM mỗi 2 phút (xem infra/jenkins/casc.yaml).

def inTestImage(String command) {
    sh "docker run --rm --volumes-from ${env.JENKINS_CONTAINER} -w '${env.WORKSPACE}' ${env.TEST_IMAGE} ${command}"
}

pipeline {
    agent any

    options {
        disableConcurrentBuilds()
        timeout(time: 45, unit: 'MINUTES')
        buildDiscarder(logRotator(numToKeepStr: '20'))
    }

    environment {
        TEST_IMAGE = 'medallion-test:4.1'
        JENKINS_CONTAINER = 'medallion-jenkins'
        DAGS_VOLUME = 'medallion-poc_airflow_dags'
        JOBS_VOLUME = 'medallion-poc_airflow_jobs'
    }

    stages {
        stage('Checkout') {
            steps {
                sh 'git log -1 --format="commit %h: %s (%an)"'
            }
        }

        stage('Test image') {
            steps {
                sh 'docker image inspect "$TEST_IMAGE" >/dev/null 2>&1 || docker build -t "$TEST_IMAGE" infra/test'
            }
        }

        stage('Lint') {
            steps {
                inTestImage('flake8 jobs dags data_gen tests infra ci bench')
            }
        }

        stage('Unit test') {
            steps {
                // Container test chạy bằng user airflow (uid 50000), nên mở quyền ghi cho thư mục báo cáo.
                sh 'rm -rf reports && mkdir -m 777 reports'
                inTestImage('pytest -q -p no:cacheprovider --junitxml=reports/junit.xml')
            }
            post {
                always {
                    junit 'reports/junit.xml'
                }
            }
        }

        stage('DAG check') {
            steps {
                inTestImage('python ci/check_dags.py dags')
            }
        }

        stage('Deploy') {
            steps {
                sh '''
                    docker run --rm --user 0:0 --volumes-from "$JENKINS_CONTAINER" \
                        -v "$DAGS_VOLUME:/deploy/dags" -v "$JOBS_VOLUME:/deploy/jobs" \
                        "$TEST_IMAGE" bash "$WORKSPACE/ci/deploy.sh" "$WORKSPACE" "$GIT_COMMIT"
                '''
            }
        }
    }

    post {
        success {
            echo "CI_OK commit=${env.GIT_COMMIT} đã deploy vào Airflow"
        }
        failure {
            echo "CI_FAILED commit=${env.GIT_COMMIT}: không deploy, Airflow giữ phiên bản cũ"
        }
    }
}
