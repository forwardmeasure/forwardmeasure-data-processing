#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# Spark executor arguments follow Apache Spark v4.2.0's Kubernetes entrypoint:
# https://github.com/apache/spark/blob/v4.2.0/resource-managers/kubernetes/docker/src/main/dockerfiles/spark/entrypoint.sh
set -euo pipefail
if [[ "${1:-}" == executor ]]; then
  shift
  fdp_executor_java_options=()
  while IFS= read -r fdp_spark_java_option; do
    if [[ "$fdp_spark_java_option" =~ ^SPARK_JAVA_OPT_[0-9]+$ ]]; then
      fdp_executor_java_options+=("${!fdp_spark_java_option}")
    fi
  done < <(compgen -A variable SPARK_JAVA_OPT_ | sort -V)
  fdp_executor_classpath="/deployments/application.jar:/deployments/dependency/*:${SPARK_CONF_DIR:-/opt/spark/conf}:${SPARK_EXTRA_CLASSPATH:-}"
  exec java "${fdp_executor_java_options[@]}" \
    "-Xms${SPARK_EXECUTOR_MEMORY:?}" "-Xmx${SPARK_EXECUTOR_MEMORY:?}" \
    -cp "$fdp_executor_classpath" \
    org.apache.spark.scheduler.cluster.k8s.KubernetesExecutorBackend \
    --driver-url "${SPARK_DRIVER_URL:?}" \
    --executor-id "${SPARK_EXECUTOR_ID:?}" \
    --cores "${SPARK_EXECUTOR_CORES:?}" \
    --app-id "${SPARK_APPLICATION_ID:?}" \
    --hostname "${SPARK_EXECUTOR_POD_IP:?}" \
    --resourceProfileId "${SPARK_RESOURCE_PROFILE_ID:-0}" \
    --podName "${SPARK_EXECUTOR_POD_NAME:?}" "$@"
fi
exec java -jar /deployments/application.jar "$@"
