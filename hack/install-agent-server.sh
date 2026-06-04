#!/bin/bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -e
set -u
set -o pipefail

ROOT=$(git rev-parse --show-toplevel)
cd "${ROOT}"

# Source the environment variables if configured.
if [[ -f .poc-dev-env.sh ]] && [[ -z "${NO_DEV_ENV:-}" ]]; then
  source .poc-dev-env.sh
fi

# ANSI color codes for prettier output
COLOR_CYAN='\033[1;36m'
COLOR_RESET='\033[0m'

function log_step() {
  local step_name="$1"
  echo -e "${COLOR_CYAN}[step]: ${step_name}${COLOR_RESET}"
}

function usage() {
  echo "Usage: $0 [options]"
  echo ""
  echo "Options:"
  echo "  --deploy-all                          Deploy all"
  echo "  --delete-all                          Delete all"
  echo "  --deploy-agent-server                 Deploy agent-server ActorTemplate using ko"
  echo "  --delete-agent-server                 Delete agent-server ActorTemplate from cluster"
  echo "  --deploy-ingress-broker               Deploy ingress-broker Deployment+Service using ko"
  echo "  --delete-ingress-broker               Delete ingress-broker resources from cluster"
  echo "  --deploy-mcp-server                   Deploy mcp-server Deployment+Service using ko"
  echo "  --delete-mcp-server                   Delete mcp-server resources from cluster"
  echo "  --deploy-egress-broker                Deploy egress-broker Deployment+Service using ko"
  echo "  --delete-egress-broker                Delete egress-broker resources from cluster"
  echo "  -h, --help                            Show this help message"
}

run_kubectl() {
  kubectl \
    ${KUBECTL_CONTEXT:+--context=${KUBECTL_CONTEXT}} \
    "$@"
}

run_ko() {
  ko apply \
    ${KUBECTL_CONTEXT:+--context=${KUBECTL_CONTEXT}} \
    "$@"
}

deploy_agent_server() {
  log_step "deploy_agent_server"

  # Check dependencies
  if [[ -z "${GOOGLE_API_KEY:-}" ]]; then
    echo "Error: GOOGLE_API_KEY environment variable must be set" >&2
    exit 1
  fi
  if [[ -z "${BUCKET_NAME:-}" ]]; then
    echo "Error: BUCKET_NAME environment variable must be set" >&2
    exit 1
  fi

  echo "Using GCS Bucket: ${BUCKET_NAME}"

  # Render template and apply with ko
  sed -e "s|\${GOOGLE_API_KEY}|${GOOGLE_API_KEY}|g" \
      -e "s|\${BUCKET_NAME}|${BUCKET_NAME}|g" \
      deploy/agent-server.yaml.tmpl \
      | run_ko -f -
}

delete_agent_server() {
  log_step "delete_agent_server"

  # Delete resources using a dummy key and bucket so credentials aren't required for deletion
  sed -e "s|\${GOOGLE_API_KEY}|dummy-key|g" \
      -e "s|\${BUCKET_NAME}|dummy-bucket|g" \
      deploy/agent-server.yaml.tmpl \
      | run_kubectl delete --ignore-not-found -f -
}

deploy_ingress_broker() {
  log_step "deploy_ingress_broker"
  run_ko -f deploy/ingress-broker.yaml.tmpl
}

delete_ingress_broker() {
  log_step "delete_ingress_broker"
  run_kubectl delete --ignore-not-found -f deploy/ingress-broker.yaml.tmpl
}

# Deploy the MCP server hosting the calculator tool. `ko apply` builds the
# image from cmd/mcp-server, pushes it to ${KO_DOCKER_REPO}, and applies the
# rendered manifest, which causes a rollout of the Deployment.
deploy_mcp_server() {
  log_step "deploy_mcp_server"
  run_ko -f deploy/mcp-server.yaml.tmpl
}

delete_mcp_server() {
  log_step "delete_mcp_server"
  run_kubectl delete --ignore-not-found -f deploy/mcp-server.yaml.tmpl
}

# Deploy the egress-broker that buffers MCP tool calls across actor
# suspend/resume cycles. `ko apply` builds the image from cmd/egress-broker,
# pushes it to ${KO_DOCKER_REPO}, and applies the rendered manifest, which
# triggers a rollout of the Deployment.
deploy_egress_broker() {
  log_step "deploy_egress_broker"
  run_ko -f deploy/egress-broker.yaml.tmpl
}

delete_egress_broker() {
  log_step "delete_egress_broker"
  run_kubectl delete --ignore-not-found -f deploy/egress-broker.yaml.tmpl
}

deploy_k8s_ns() {
  log_step "create k8s ns"
  run_kubectl apply -f deploy/ns.yaml
}

delete_k8s_ns() {
  log_step "delete k8s ns"
  run_kubectl delete --ignore-not-found -f deploy/ns.yaml
}

deploy_all() {
  log_step "deploy_all"
  deploy_k8s_ns
  deploy_mcp_server
  deploy_egress_broker
  deploy_agent_server
  deploy_ingress_broker
}

delete_all() {
  log_step "delete_all"
  delete_agent_server
  delete_ingress_broker
  delete_egress_broker
  delete_mcp_server
  delete_k8s_ns
}

if [ "$#" -eq 0 ]; then
  usage
  exit 1
fi

# If -h or --help appears anywhere in the command line, print the usage and exit.
for arg in "$@"; do
  case "$arg" in
    -h|--help)
      usage
      exit 0
      ;;
  esac
done

while [[ "$#" -gt 0 ]]; do
  case $1 in
    --deploy-all) deploy_all ;;
    --delete-all) delete_all ;;
    --deploy-agent-server) deploy_agent_server ;;
    --delete-agent-server) delete_agent_server ;;
    --deploy-ingress-broker) deploy_ingress_broker ;;
    --delete-ingress-broker) delete_ingress_broker ;;
    --deploy-mcp-server) deploy_mcp_server ;;
    --delete-mcp-server) delete_mcp_server ;;
    --deploy-egress-broker) deploy_egress_broker ;;
    --delete-egress-broker) delete_egress_broker ;;
    --redeploy-egress-broker) redeploy_egress_broker ;;
    *)
      echo "Error: unknown option: $1" >&2
      echo ""
      usage
      exit 1
      ;;
  esac
  shift
done
