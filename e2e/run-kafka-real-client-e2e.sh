#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
delay_dir="$(cd "${script_dir}/.." && pwd)"
kafka_dir="${NEREUS_DELAY_KAFKA_CHECKOUT:-${delay_dir}/../../kafka-worktrees/nereus-delay-k1}"
gradle_user_home="${NEREUS_DELAY_KAFKA_GRADLE_USER_HOME:-/tmp/nereus-delay-kafka-e2e-gradle}"
compose_project="nereus-delay-kafka-e2e-$(date +%s)-$$"
compose_file="${script_dir}/docker-compose.kafka.yml"
compose=(docker compose -p "${compose_project}" -f "${compose_file}")
image="nereus-delay-kafka-k1:${compose_project}"
image_context="$(mktemp -d -t nereus-delay-k1-image.XXXXXX)"
base_port=$((19092 + ($$ % 500)))
broker_1_port="${KAFKA_BROKER_1_PORT:-${base_port}}"
broker_2_port="${KAFKA_BROKER_2_PORT:-$((base_port + 1))}"
broker_3_port="${KAFKA_BROKER_3_PORT:-$((base_port + 2))}"
cluster_id="${KAFKA_CLUSTER_ID:-MkU3OEVBNTcwNTJENDM2Qk}"
client_jar="${NEREUS_DELAY_KAFKA_CLIENT_JAR:-${kafka_dir}/clients/build/libs/kafka-clients-4.4.0-SNAPSHOT.jar}"
bootstrap_all="127.0.0.1:${broker_1_port},127.0.0.1:${broker_2_port},127.0.0.1:${broker_3_port}"
bootstrap_survivors="127.0.0.1:${broker_2_port},127.0.0.1:${broker_3_port}"
topic_1="${KAFKA_DELAY_E2E_TOPIC_1:-nereus-delay-k1-topic-1}"
source_topic="${KAFKA_DELAY_E2E_SOURCE_TOPIC:-nereus-delay-source-topic}"
mutation_topic="${KAFKA_DELAY_E2E_MUTATION_TOPIC:-nereus-delay-mutation-topic}"
mutation_worker_topic="${KAFKA_DELAY_E2E_MUTATION_WORKER_TOPIC:-nereus-delay-mutation-worker-topic}"
route_worker_topic="${KAFKA_DELAY_E2E_ROUTE_WORKER_TOPIC:-nereus-delay-route-worker-topic}"
worker_topic="${KAFKA_DELAY_E2E_WORKER_TOPIC:-nereus-delay-worker-topic}"
worker_destination_topic="${KAFKA_DELAY_E2E_WORKER_DESTINATION_TOPIC:-nereus-delay-worker-destination-topic}"
k2_target_topic="${KAFKA_DELAY_E2E_K2_TARGET_TOPIC:-nereus-delay-k2-target}"
k2_receipt_topic="${KAFKA_DELAY_E2E_K2_RECEIPT_TOPIC:-nereus-delay-k2-receipt}"
with_oxia="${NEREUS_DELAY_KAFKA_WITH_OXIA:-0}"
route_failover="${NEREUS_DELAY_KAFKA_ROUTE_FAILOVER:-0}"
route_failover_only="${NEREUS_DELAY_KAFKA_ROUTE_FAILOVER_ONLY:-0}"
multi_shard_only="${NEREUS_DELAY_KAFKA_MULTI_SHARD_ONLY:-0}"
k2_failover="${NEREUS_DELAY_KAFKA_K2_FAILOVER:-0}"
k2_failover_only="${NEREUS_DELAY_KAFKA_K2_FAILOVER_ONLY:-0}"
k2_response_loss="${NEREUS_DELAY_KAFKA_K2_RESPONSE_LOSS:-0}"
k2_response_loss_only="${NEREUS_DELAY_KAFKA_K2_RESPONSE_LOSS_ONLY:-0}"
target_baseline_publication_only="${NEREUS_DELAY_KAFKA_TARGET_BASELINE_PUBLICATION_ONLY:-0}"
target_baseline_checkpoint_only="${NEREUS_DELAY_KAFKA_TARGET_BASELINE_CHECKPOINT_ONLY:-0}"
target_native_checkpoint_only="${NEREUS_DELAY_KAFKA_TARGET_NATIVE_CHECKPOINT_ONLY:-0}"
target_native_recovery_only="${NEREUS_DELAY_KAFKA_TARGET_NATIVE_RECOVERY_ONLY:-0}"
target_baseline_reclaim_only="${NEREUS_DELAY_KAFKA_TARGET_BASELINE_RECLAIM_ONLY:-0}"
target_legacy_catalog_only="${NEREUS_DELAY_KAFKA_TARGET_LEGACY_CATALOG_ONLY:-0}"
pulsar_target_baseline_publication_only="${NEREUS_DELAY_PULSAR_TARGET_BASELINE_PUBLICATION_ONLY:-0}"
pulsar_target_managed_completion_only="${NEREUS_DELAY_PULSAR_TARGET_MANAGED_COMPLETION_ONLY:-0}"
pulsar_target_managed_unknown_only="${NEREUS_DELAY_PULSAR_TARGET_MANAGED_UNKNOWN_ONLY:-0}"
pulsar_target_managed_recovery_only="${NEREUS_DELAY_PULSAR_TARGET_MANAGED_RECOVERY_ONLY:-0}"
pulsar_target_native_only="${NEREUS_DELAY_PULSAR_TARGET_NATIVE_ONLY:-0}"
worker_destination_response_loss="${NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS:-0}"
worker_destination_response_loss_only="${NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS_ONLY:-0}"
source_ack_response_loss="${NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS:-0}"
source_ack_response_loss_only="${NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS_ONLY:-0}"
target_worker_source_only="${NEREUS_DELAY_KAFKA_TARGET_WORKER_SOURCE_ONLY:-0}"
b6_legacy_replay_only="${NEREUS_DELAY_KAFKA_B6_LEGACY_REPLAY_ONLY:-0}"
source_ack_network_loss_only="${NEREUS_DELAY_KAFKA_TARGET_SOURCE_ACK_NETWORK_LOSS_ONLY:-0}"
source_ack_process_crash_only="${NEREUS_DELAY_KAFKA_TARGET_SOURCE_ACK_PROCESS_CRASH_ONLY:-0}"
fetch_response_loss_only="${NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_ONLY:-0}"
fetch_response_loss_process_crash_only="${NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_PROCESS_CRASH_ONLY:-0}"
retention_floor_only="${NEREUS_DELAY_KAFKA_RETENTION_FLOOR_ONLY:-0}"
retention_floor_process_crash_only="${NEREUS_DELAY_KAFKA_RETENTION_FLOOR_PROCESS_CRASH_ONLY:-0}"
process_crash_only="${NEREUS_DELAY_KAFKA_PROCESS_CRASH_ONLY:-0}"
worker_process_crash_only="${NEREUS_DELAY_KAFKA_WORKER_PROCESS_CRASH_ONLY:-0}"
worker_ack_process_crash_only="${NEREUS_DELAY_KAFKA_WORKER_ACK_PROCESS_CRASH_ONLY:-0}"
worker_ack_process_crash_state_dump_dir="${NEREUS_DELAY_KAFKA_WORKER_ACK_PROCESS_CRASH_STATE_DUMP_DIR:-}"
broker_process_crash_only="${NEREUS_DELAY_KAFKA_BROKER_PROCESS_CRASH_ONLY:-0}"
broker_process_crash_state_dump_dir="${NEREUS_DELAY_KAFKA_BROKER_PROCESS_CRASH_STATE_DUMP_DIR:-}"
leader_placement_only="${NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_ONLY:-0}"
leader_placement_state_dump_dir="${NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_STATE_DUMP_DIR:-}"
broker_network_partition_only="${NEREUS_DELAY_KAFKA_BROKER_NETWORK_PARTITION_ONLY:-0}"
broker_network_state_dump_dir="${NEREUS_DELAY_KAFKA_BROKER_NETWORK_PARTITION_STATE_DUMP_DIR:-}"
broker_tcp_cut_only="${NEREUS_DELAY_KAFKA_BROKER_TCP_CUT_ONLY:-0}"
broker_tcp_state_dump_dir="${NEREUS_DELAY_KAFKA_BROKER_TCP_CUT_STATE_DUMP_DIR:-}"
half_open_only="${NEREUS_DELAY_KAFKA_HALF_OPEN_ONLY:-0}"
half_open_state_dump_dir="${NEREUS_DELAY_KAFKA_HALF_OPEN_STATE_DUMP_DIR:-}"
half_open_channel_deadline_ms="${NEREUS_DELAY_KAFKA_HALF_OPEN_CHANNEL_DEADLINE_MS:-10000}"
if [[ "${source_ack_network_loss_only}" == "1" || "${source_ack_process_crash_only}" == "1" ]]; then
  broker_1_bind_port="${KAFKA_BROKER_1_BIND_PORT:-$((broker_1_port + 100))}"
  broker_2_bind_port="${KAFKA_BROKER_2_BIND_PORT:-$((broker_2_port + 100))}"
  broker_3_bind_port="${KAFKA_BROKER_3_BIND_PORT:-$((broker_3_port + 100))}"
elif [[ "${broker_tcp_cut_only}" == "1" || "${half_open_only}" == "1" ]]; then
  broker_1_bind_port="${KAFKA_BROKER_1_BIND_PORT:-$((broker_1_port + 100))}"
  broker_2_bind_port="${KAFKA_BROKER_2_BIND_PORT:-${broker_2_port}}"
  broker_3_bind_port="${KAFKA_BROKER_3_BIND_PORT:-${broker_3_port}}"
else
  broker_1_bind_port="${KAFKA_BROKER_1_BIND_PORT:-${broker_1_port}}"
  broker_2_bind_port="${KAFKA_BROKER_2_BIND_PORT:-${broker_2_port}}"
  broker_3_bind_port="${KAFKA_BROKER_3_BIND_PORT:-${broker_3_port}}"
fi
oxia_checkout="${NEREUS_DELAY_KAFKA_OXIA_CHECKOUT:-${delay_dir}/../../oxia}"
oxia_port="${NEREUS_DELAY_KAFKA_OXIA_PORT:-$((16650 + ($$ % 100)))}"
oxia_compose_project="nereus-delay-kafka-oxia-e2e-$(date +%s)-$$"
oxia_compose_file="${script_dir}/docker-compose.oxia.yml"
oxia_compose=(docker compose -p "${oxia_compose_project}" -f "${oxia_compose_file}")
oxia_endpoint="127.0.0.1:${oxia_port}"

if [[ "${with_oxia}" != "0" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WITH_OXIA must be 0 or 1" >&2
  exit 1
fi
if [[ "${route_failover}" != "0" && "${route_failover}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_ROUTE_FAILOVER must be 0 or 1" >&2
  exit 1
fi
if [[ "${route_failover_only}" != "0" && "${route_failover_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_ROUTE_FAILOVER_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${multi_shard_only}" != "0" && "${multi_shard_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_MULTI_SHARD_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${k2_failover}" != "0" && "${k2_failover}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_K2_FAILOVER must be 0 or 1" >&2
  exit 1
fi
if [[ "${k2_failover_only}" != "0" && "${k2_failover_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_K2_FAILOVER_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${k2_response_loss}" != "0" && "${k2_response_loss}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_K2_RESPONSE_LOSS must be 0 or 1" >&2
  exit 1
fi
if [[ "${k2_response_loss_only}" != "0" && "${k2_response_loss_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_K2_RESPONSE_LOSS_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${target_baseline_publication_only}" != "0" && "${target_baseline_publication_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_TARGET_BASELINE_PUBLICATION_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${target_baseline_checkpoint_only}" != "0" && "${target_baseline_checkpoint_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_TARGET_BASELINE_CHECKPOINT_ONLY must be 0 or 1" >&2
  exit 1
fi
case "${target_baseline_checkpoint_only}:${target_native_checkpoint_only}:${target_native_recovery_only}:${target_baseline_reclaim_only}:${target_legacy_catalog_only}" in
  0:0:0:0:0|0:0:1:0:0|0:0:0:1:0|0:0:0:0:1) target_checkpoint_only=0 ;;
  1:0:0:0:0|0:1:0:0:0) target_checkpoint_only=1 ;;
  *) echo "Select at most one Target checkpoint, Native recovery, BASELINE reclaim or legacy Catalog mode (0 or 1)" >&2; exit 1 ;;
esac
if [[ "${target_legacy_catalog_only}" == "1" ]]; then
  test -r "${NEREUS_DELAY_K2_LEGACY_CATALOG_CLASSPATH:?provide the historical writer classpath file}"
fi
case "${NEREUS_DELAY_K2_MANAGEMENT_MTLS:-0}" in
  0) ;;
  1) test "${target_legacy_catalog_only}" = 1
     test -r "${NEREUS_DELAY_K2_TLS_DIRECTORY:?use the legacy Catalog runner}/broker/server-ssl.properties"
     compose+=(-f "${script_dir}/docker-compose.kafka-k2-mtls.yml") ;;
  *) echo "NEREUS_DELAY_K2_MANAGEMENT_MTLS must be 0 or 1" >&2; exit 1 ;;
esac
case "${NEREUS_DELAY_K2_VERIFY_V6:-0}" in
  0) ;;
  1) test "${NEREUS_DELAY_K2_MANAGEMENT_MTLS:-0}" = 1 ;;
  *) echo "NEREUS_DELAY_K2_VERIFY_V6 must be 0 or 1" >&2; exit 1 ;;
esac
case "${NEREUS_DELAY_K2_VERIFY_COLD:-0}" in
  0) ;;
  1) test "${NEREUS_DELAY_K2_VERIFY_V6:-0}" = 1 ;;
  *) echo "NEREUS_DELAY_K2_VERIFY_COLD must be 0 or 1" >&2; exit 1 ;;
esac
case "${NEREUS_DELAY_K2_VERIFY_RECOVERY_CREDENTIAL:-0}" in
  0) ;;
  1) test "${NEREUS_DELAY_K2_VERIFY_COLD:-0}" = 1 ;;
  *) echo "NEREUS_DELAY_K2_VERIFY_RECOVERY_CREDENTIAL must be 0 or 1" >&2; exit 1 ;;
esac
case "${NEREUS_DELAY_K2_VERIFY_CHECKPOINT:-0}" in
  0) ;;
  1) test "${NEREUS_DELAY_K2_VERIFY_V6:-0}" = 1 && test "${NEREUS_DELAY_K2_VERIFY_COLD:-0}" = 0 || exit 1 ;;
  *) echo "NEREUS_DELAY_K2_VERIFY_CHECKPOINT must be 0 or 1" >&2; exit 1 ;;
esac
if [[ "${pulsar_target_baseline_publication_only}" != "0" && "${pulsar_target_baseline_publication_only}" != "1" ]]; then
  echo "NEREUS_DELAY_PULSAR_TARGET_BASELINE_PUBLICATION_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${pulsar_target_managed_completion_only}" != "0" && "${pulsar_target_managed_completion_only}" != "1" ]]; then
  echo "NEREUS_DELAY_PULSAR_TARGET_MANAGED_COMPLETION_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${pulsar_target_managed_unknown_only}" != "0" && "${pulsar_target_managed_unknown_only}" != "1" ]]; then
  echo "NEREUS_DELAY_PULSAR_TARGET_MANAGED_UNKNOWN_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${pulsar_target_managed_recovery_only}" != "0" && "${pulsar_target_managed_recovery_only}" != "1" ]]; then
  echo "NEREUS_DELAY_PULSAR_TARGET_MANAGED_RECOVERY_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${pulsar_target_native_only}" != "0" && "${pulsar_target_native_only}" != "1" ]]; then
  echo "NEREUS_DELAY_PULSAR_TARGET_NATIVE_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${worker_destination_response_loss}" != "0" && "${worker_destination_response_loss}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS must be 0 or 1" >&2
  exit 1
fi
if [[ "${worker_destination_response_loss_only}" != "0" && "${worker_destination_response_loss_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${source_ack_response_loss}" != "0" && "${source_ack_response_loss}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS must be 0 or 1" >&2
  exit 1
fi
if [[ "${source_ack_response_loss_only}" != "0" && "${source_ack_response_loss_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${target_worker_source_only}" != "0" && "${target_worker_source_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_TARGET_WORKER_SOURCE_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${b6_legacy_replay_only}" != "0" && "${b6_legacy_replay_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_B6_LEGACY_REPLAY_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${source_ack_network_loss_only}" != "0" && "${source_ack_network_loss_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_TARGET_SOURCE_ACK_NETWORK_LOSS_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${source_ack_process_crash_only}" != "0" && "${source_ack_process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_TARGET_SOURCE_ACK_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${fetch_response_loss_only}" != "0" && "${fetch_response_loss_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${fetch_response_loss_process_crash_only}" != "0" && "${fetch_response_loss_process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${retention_floor_only}" != "0" && "${retention_floor_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_RETENTION_FLOOR_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${retention_floor_process_crash_only}" != "0" && "${retention_floor_process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_RETENTION_FLOOR_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${fetch_response_loss_process_crash_only}" == "1" && "${fetch_response_loss_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_PROCESS_CRASH_ONLY requires NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_ONLY=1" >&2
  exit 1
fi
if [[ "${retention_floor_process_crash_only}" == "1" && "${retention_floor_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_RETENTION_FLOOR_PROCESS_CRASH_ONLY requires NEREUS_DELAY_KAFKA_RETENTION_FLOOR_ONLY=1" >&2
  exit 1
fi
if [[ "${process_crash_only}" != "0" && "${process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${worker_process_crash_only}" != "0" && "${worker_process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${worker_ack_process_crash_only}" != "0" && "${worker_ack_process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_ACK_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${broker_process_crash_only}" != "0" && "${broker_process_crash_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_BROKER_PROCESS_CRASH_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${leader_placement_only}" != "0" && "${leader_placement_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${broker_network_partition_only}" != "0" && "${broker_network_partition_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_BROKER_NETWORK_PARTITION_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${broker_tcp_cut_only}" != "0" && "${broker_tcp_cut_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_BROKER_TCP_CUT_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${half_open_only}" != "0" && "${half_open_only}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_HALF_OPEN_ONLY must be 0 or 1" >&2
  exit 1
fi
if [[ "${broker_tcp_cut_only}" == "1" && "${half_open_only}" == "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_BROKER_TCP_CUT_ONLY and NEREUS_DELAY_KAFKA_HALF_OPEN_ONLY are exclusive" >&2
  exit 1
fi
for broker_bind_port in "${broker_1_bind_port}" "${broker_2_bind_port}" "${broker_3_bind_port}"; do
  if (( broker_bind_port <= 0 || broker_bind_port > 65535 )); then
    echo "Kafka Broker bind ports must be 1..65535" >&2
    exit 1
  fi
done
if ! [[ "${half_open_channel_deadline_ms}" =~ ^[1-9][0-9]*$ ]]; then
  echo "NEREUS_DELAY_KAFKA_HALF_OPEN_CHANNEL_DEADLINE_MS must be a positive integer" >&2
  exit 1
fi
if [[ "${broker_process_crash_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_BROKER_PROCESS_CRASH_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${leader_placement_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${worker_process_crash_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_PROCESS_CRASH_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${worker_ack_process_crash_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_ACK_PROCESS_CRASH_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${broker_network_partition_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_BROKER_NETWORK_PARTITION_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${route_failover}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_ROUTE_FAILOVER requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${route_failover_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_ROUTE_FAILOVER_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${route_failover_only}" == "1" && "${route_failover}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_ROUTE_FAILOVER_ONLY requires NEREUS_DELAY_KAFKA_ROUTE_FAILOVER=1" >&2
  exit 1
fi
if [[ "${multi_shard_only}" == "1" && "${with_oxia}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_MULTI_SHARD_ONLY requires NEREUS_DELAY_KAFKA_WITH_OXIA=1" >&2
  exit 1
fi
if [[ "${multi_shard_only}" == "1" && ("${route_failover}" == "1" || "${route_failover_only}" == "1") ]]; then
  echo "NEREUS_DELAY_KAFKA_MULTI_SHARD_ONLY cannot be combined with accepted-route failover mode" >&2
  exit 1
fi
if [[ "${k2_failover_only}" == "1" && "${k2_failover}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_K2_FAILOVER_ONLY requires NEREUS_DELAY_KAFKA_K2_FAILOVER=1" >&2
  exit 1
fi
if [[ "${k2_response_loss_only}" == "1" && "${k2_response_loss}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_K2_RESPONSE_LOSS_ONLY requires NEREUS_DELAY_KAFKA_K2_RESPONSE_LOSS=1" >&2
  exit 1
fi
if [[ "${worker_destination_response_loss_only}" == "1" && "${worker_destination_response_loss}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS_ONLY requires NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS=1" >&2
  exit 1
fi
if [[ "${source_ack_response_loss_only}" == "1" && "${source_ack_response_loss}" != "1" ]]; then
  echo "NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS_ONLY requires NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS=1" >&2
  exit 1
fi
if [[ "${k2_response_loss}" == "1" && "${k2_failover}" == "1" ]]; then
  echo "K2 response-loss and broker-failover modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${route_failover_only}" == "1" && "${k2_failover_only}" == "1" ]]; then
  echo "route and K2 failover-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${route_failover_only}" == "1" && "${k2_response_loss_only}" == "1" ]]; then
  echo "route and K2 response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${k2_failover_only}" == "1" && "${k2_response_loss_only}" == "1" ]]; then
  echo "K2 failover and response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${worker_destination_response_loss_only}" == "1" && "${route_failover_only}" == "1" ]]; then
  echo "route and Kafka Worker destination response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${worker_destination_response_loss_only}" == "1" && "${k2_failover_only}" == "1" ]]; then
  echo "K2 failover and Kafka Worker destination response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${worker_destination_response_loss_only}" == "1" && "${k2_response_loss_only}" == "1" ]]; then
  echo "K2 response-loss and Kafka Worker destination response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${source_ack_response_loss_only}" == "1" && "${route_failover_only}" == "1" ]]; then
  echo "route and Kafka Worker source ACK response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${source_ack_response_loss_only}" == "1" && "${k2_failover_only}" == "1" ]]; then
  echo "K2 failover and Kafka Worker source ACK response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${source_ack_response_loss_only}" == "1" && "${k2_response_loss_only}" == "1" ]]; then
  echo "K2 response-loss and Kafka Worker source ACK response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${source_ack_response_loss_only}" == "1" && "${worker_destination_response_loss_only}" == "1" ]]; then
  echo "Kafka Worker destination and source ACK response-loss-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${fetch_response_loss_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1") ]]; then
  echo "Kafka Fetch response-loss-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${retention_floor_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1") ]]; then
  echo "Kafka retention-floor-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${process_crash_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1") ]]; then
  echo "Kafka process-crash-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${broker_process_crash_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1" || "${process_crash_only}" == "1"
        || "${route_failover}" == "1" || "${k2_failover}" == "1"
        || "${k2_response_loss}" == "1" || "${worker_destination_response_loss}" == "1"
        || "${source_ack_response_loss}" == "1") ]]; then
  echo "Kafka Broker process-crash-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${leader_placement_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1" || "${process_crash_only}" == "1"
        || "${worker_process_crash_only}" == "1" || "${worker_ack_process_crash_only}" == "1"
        || "${broker_process_crash_only}" == "1" || "${broker_network_partition_only}" == "1"
        || "${broker_tcp_cut_only}" == "1" || "${route_failover}" == "1"
        || "${k2_failover}" == "1" || "${k2_response_loss}" == "1"
        || "${worker_destination_response_loss}" == "1"
        || "${source_ack_response_loss}" == "1") ]]; then
  echo "Kafka leader-placement-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${worker_process_crash_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1" || "${process_crash_only}" == "1"
        || "${broker_process_crash_only}" == "1" || "${broker_network_partition_only}" == "1"
        || "${route_failover}" == "1" || "${k2_failover}" == "1"
        || "${k2_response_loss}" == "1" || "${worker_destination_response_loss}" == "1"
        || "${source_ack_response_loss}" == "1") ]]; then
  echo "Kafka Worker process-crash-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${worker_ack_process_crash_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1" || "${process_crash_only}" == "1"
        || "${worker_process_crash_only}" == "1" || "${broker_process_crash_only}" == "1"
        || "${broker_network_partition_only}" == "1"
        || "${route_failover}" == "1" || "${k2_failover}" == "1"
        || "${k2_response_loss}" == "1" || "${worker_destination_response_loss}" == "1"
        || "${source_ack_response_loss}" == "1") ]]; then
  echo "Kafka Worker ACK process-crash-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${broker_network_partition_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1" || "${process_crash_only}" == "1"
        || "${broker_process_crash_only}" == "1"
        || "${route_failover}" == "1" || "${k2_failover}" == "1"
        || "${k2_response_loss}" == "1" || "${worker_destination_response_loss}" == "1"
        || "${source_ack_response_loss}" == "1") ]]; then
  echo "Kafka Broker network-partition-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi
if [[ "${broker_tcp_cut_only}" == "1" && ("${route_failover_only}" == "1"
        || "${k2_failover_only}" == "1" || "${k2_response_loss_only}" == "1"
        || "${worker_destination_response_loss_only}" == "1"
        || "${source_ack_response_loss_only}" == "1"
        || "${fetch_response_loss_only}" == "1"
        || "${retention_floor_only}" == "1" || "${process_crash_only}" == "1"
        || "${worker_process_crash_only}" == "1" || "${worker_ack_process_crash_only}" == "1"
        || "${broker_process_crash_only}" == "1" || "${broker_network_partition_only}" == "1"
        || "${route_failover}" == "1" || "${k2_failover}" == "1"
        || "${k2_response_loss}" == "1" || "${worker_destination_response_loss}" == "1"
        || "${source_ack_response_loss}" == "1") ]]; then
  echo "Kafka Broker raw TCP cut-only mode is mutually exclusive with other focused modes" >&2
  exit 1
fi

if [[ "${source_ack_network_loss_only}" == "1" || "${source_ack_process_crash_only}" == "1" ]]; then
  for focused_mode in "${route_failover}" "${route_failover_only}" "${multi_shard_only}" \
    "${k2_failover}" "${k2_failover_only}" "${k2_response_loss}" "${k2_response_loss_only}" \
    "${worker_destination_response_loss}" "${worker_destination_response_loss_only}" \
    "${source_ack_response_loss}" "${source_ack_response_loss_only}" "${target_worker_source_only}" \
    "${fetch_response_loss_only}" "${fetch_response_loss_process_crash_only}" \
    "${retention_floor_only}" "${retention_floor_process_crash_only}" "${process_crash_only}" \
    "${worker_process_crash_only}" "${worker_ack_process_crash_only}" "${broker_process_crash_only}" \
    "${leader_placement_only}" "${broker_network_partition_only}" "${broker_tcp_cut_only}" "${half_open_only}"; do
    if [[ "${focused_mode}" != "0" ]]; then
      echo "Kafka Target source ACK network-response-loss mode is exclusive with other focused modes" >&2
      exit 1
    fi
  done
fi
if [[ "${source_ack_network_loss_only}" == "1" && "${source_ack_process_crash_only}" == "1" ]]; then
  echo "Kafka Target source ACK network-loss and process-crash-only modes are mutually exclusive" >&2
  exit 1
fi
if [[ "${target_checkpoint_only}" == "1" || "${target_native_recovery_only}" == "1" \
   || "${target_baseline_reclaim_only}" == "1" || "${target_legacy_catalog_only}" == "1" ]]; then
  for focused_mode in "${target_baseline_publication_only}" "${route_failover}" "${route_failover_only}" \
    "${multi_shard_only}" "${k2_failover}" "${k2_failover_only}" "${k2_response_loss}" \
    "${k2_response_loss_only}" "${worker_destination_response_loss}" \
    "${worker_destination_response_loss_only}" "${source_ack_response_loss}" \
    "${source_ack_response_loss_only}" "${target_worker_source_only}" "${b6_legacy_replay_only}" \
    "${source_ack_network_loss_only}" "${source_ack_process_crash_only}" "${fetch_response_loss_only}" \
    "${fetch_response_loss_process_crash_only}" "${retention_floor_only}" \
    "${retention_floor_process_crash_only}" "${process_crash_only}" "${worker_process_crash_only}" \
    "${worker_ack_process_crash_only}" "${broker_process_crash_only}" "${leader_placement_only}" \
    "${broker_network_partition_only}" "${broker_tcp_cut_only}" "${half_open_only}"; do
    if [[ "${focused_mode}" != "0" ]]; then
      echo "Target checkpoint, Native recovery, BASELINE reclaim and legacy Catalog modes exclude other focused Kafka modes" >&2
      exit 1
    fi
  done
fi
if (( pulsar_target_baseline_publication_only + pulsar_target_managed_completion_only
    + pulsar_target_managed_unknown_only + pulsar_target_managed_recovery_only + pulsar_target_native_only > 1 )); then
  echo "Pulsar Target publication modes are mutually exclusive" >&2
  exit 1
fi
if (( pulsar_target_baseline_publication_only + pulsar_target_managed_completion_only
    + pulsar_target_managed_unknown_only + pulsar_target_managed_recovery_only + pulsar_target_native_only > 0 )); then
  for focused_mode in "${with_oxia}" "${target_baseline_publication_only}" "${target_checkpoint_only}" \
    "${target_native_recovery_only}" "${target_baseline_reclaim_only}" "${target_legacy_catalog_only}" \
    "${route_failover}" "${route_failover_only}" "${multi_shard_only}" "${k2_failover}" \
    "${k2_failover_only}" "${k2_response_loss}" "${k2_response_loss_only}" \
    "${worker_destination_response_loss}" "${worker_destination_response_loss_only}" \
    "${source_ack_response_loss}" "${source_ack_response_loss_only}" "${target_worker_source_only}" \
    "${b6_legacy_replay_only}" "${source_ack_network_loss_only}" "${source_ack_process_crash_only}" \
    "${fetch_response_loss_only}" "${fetch_response_loss_process_crash_only}" "${retention_floor_only}" \
    "${retention_floor_process_crash_only}" "${process_crash_only}" "${worker_process_crash_only}" \
    "${worker_ack_process_crash_only}" "${broker_process_crash_only}" "${leader_placement_only}" \
    "${broker_network_partition_only}" "${broker_tcp_cut_only}" "${half_open_only}"; do
    if [[ "${focused_mode}" != "0" ]]; then
      echo "Target Pulsar publication-only modes are exclusive with other focused Kafka modes" >&2
      exit 1
    fi
  done
fi

if [[ "${worker_destination_response_loss}" == "1" ]]; then
  export NEREUS_DELAY_KAFKA_WORKER_DESTINATION_RESPONSE_LOSS=1
fi
if [[ "${source_ack_response_loss}" == "1" ]]; then
  export NEREUS_DELAY_KAFKA_SOURCE_ACK_RESPONSE_LOSS=1
fi

route_failover_dir="$(mktemp -d -t nereus-delay-kafka-route-failover.XXXXXX)"
route_failover_gate="${route_failover_dir}/release"
route_failover_log="${route_failover_dir}/route-worker.log"
k2_failover_dir="$(mktemp -d -t nereus-delay-kafka-k2-failover.XXXXXX)"
k2_failover_gate="${k2_failover_dir}/release"
k2_failover_ready="${k2_failover_dir}/ready"
k2_failover_log="${k2_failover_dir}/k2.log"
k2_failover_pid=""
process_crash_dir="$(mktemp -d -t nereus-delay-kafka-process-crash.XXXXXX)"
process_crash_log="${process_crash_dir}/crash.log"
worker_process_crash_dir="$(mktemp -d -t nereus-delay-kafka-worker-process-crash.XXXXXX)"
worker_process_crash_log="${worker_process_crash_dir}/crash.log"
worker_process_crash_resume_log="${worker_process_crash_dir}/resume.log"
worker_process_crash_gate="${worker_process_crash_dir}/release"
worker_process_crash_pid_file="${worker_process_crash_dir}/worker.pid"
worker_process_crash_launcher_pid=""
worker_ack_process_crash_dir="$(mktemp -d -t nereus-delay-kafka-worker-ack-process-crash.XXXXXX)"
worker_ack_process_crash_log="${worker_ack_process_crash_dir}/crash.log"
worker_ack_process_crash_resume_log="${worker_ack_process_crash_dir}/resume.log"
worker_ack_process_crash_gate="${worker_ack_process_crash_dir}/release"
worker_ack_process_crash_pid_file="${worker_ack_process_crash_dir}/worker.pid"
worker_ack_process_crash_launcher_pid=""
leader_placement_dir="$(mktemp -d -t nereus-delay-kafka-leader-placement.XXXXXX)"
broker_tcp_cut_dir="$(mktemp -d -t nereus-delay-kafka-broker-tcp-cut.XXXXXX)"
broker_tcp_cut_log="${broker_tcp_cut_dir}/proxy.log"
broker_tcp_cut_file="${broker_tcp_cut_dir}/cut"
broker_tcp_release_file="${broker_tcp_cut_dir}/release"
broker_tcp_stop_file="${broker_tcp_cut_dir}/stop"
broker_tcp_ready_file="${broker_tcp_cut_dir}/ready"
broker_tcp_ack_file="${broker_tcp_cut_dir}/cut-ack"
broker_tcp_pre_cut_file="${broker_tcp_cut_dir}/pre-cut-forward"
broker_tcp_post_cut_file="${broker_tcp_cut_dir}/post-cut-rejection"
broker_tcp_post_cut_handoff_file="${broker_tcp_cut_dir}/post-cut-handoff"
broker_tcp_proxy_pid=""
half_open_dir="$(mktemp -d -t nereus-delay-kafka-half-open.XXXXXX)"
half_open_log="${half_open_dir}/proxy.log"
half_open_hold_file="${half_open_dir}/hold"
half_open_release_file="${half_open_dir}/release"
half_open_stop_file="${half_open_dir}/stop"
half_open_ready_file="${half_open_dir}/ready"
half_open_ack_file="${half_open_dir}/hold-ack"
half_open_release_observed_file="${half_open_dir}/release-observed"
half_open_post_release_file="${half_open_dir}/post-release-forward"
half_open_worker_log="${half_open_dir}/worker.log"
half_open_worker_state_dir="${half_open_dir}/worker-state"
half_open_worker_pid=""
half_open_proxy_pid=""
offset_commit_proxy_dir="$(mktemp -d -t nereus-delay-kafka-offset-commit-proxy.XXXXXX)"
offset_commit_proxy_log="${offset_commit_proxy_dir}/proxy.log"
offset_commit_proxy_hold_file="${offset_commit_proxy_dir}/hold"
offset_commit_proxy_release_file="${offset_commit_proxy_dir}/release"
offset_commit_proxy_stop_file="${offset_commit_proxy_dir}/stop"
offset_commit_proxy_ready_file="${offset_commit_proxy_dir}/ready"
offset_commit_proxy_dropped_file="${offset_commit_proxy_dir}/dropped-responses"
offset_commit_proxy_pid=""
source_ack_crash_dir="$(mktemp -d -t nereus-delay-kafka-target-source-ack-crash.XXXXXX)"
source_ack_crash_log="${source_ack_crash_dir}/prepare.log"
source_ack_crash_resume_log="${source_ack_crash_dir}/resume.log"
source_ack_crash_state_file="${source_ack_crash_dir}/state.properties"
source_ack_crash_store_root="${source_ack_crash_dir}/target-store"
source_ack_crash_ready_file="${source_ack_crash_dir}/ready"
source_ack_crash_launcher_pid=""

cleanup() {
  if [[ -n "${half_open_state_dump_dir}" && -d "${half_open_dir}" ]]; then
    mkdir -p "${half_open_state_dump_dir}" >/dev/null 2>&1 || true
    cp -f "${half_open_log}" "${half_open_state_dump_dir}/proxy.log" >/dev/null 2>&1 || true
    cp -f "${half_open_ack_file}" "${half_open_state_dump_dir}/hold-ack" >/dev/null 2>&1 || true
    cp -f "${half_open_release_observed_file}" \
      "${half_open_state_dump_dir}/release-observed" >/dev/null 2>&1 || true
    cp -f "${half_open_post_release_file}" \
      "${half_open_state_dump_dir}/post-release-forward" >/dev/null 2>&1 || true
    cp -f "${half_open_worker_log}" "${half_open_state_dump_dir}/worker.log" >/dev/null 2>&1 || true
    if [[ -d "${half_open_worker_state_dir}" ]]; then
      mkdir -p "${half_open_state_dump_dir}/worker-state" >/dev/null 2>&1 || true
      cp -f "${half_open_worker_state_dir}/after-fresh-process.json" \
        "${half_open_state_dump_dir}/worker-state/after-fresh-process.json" >/dev/null 2>&1 || true
    fi
  fi
  if [[ -n "${worker_process_crash_launcher_pid}" ]]; then
    kill "${worker_process_crash_launcher_pid}" >/dev/null 2>&1 || true
    wait "${worker_process_crash_launcher_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${worker_ack_process_crash_launcher_pid}" ]]; then
    kill "${worker_ack_process_crash_launcher_pid}" >/dev/null 2>&1 || true
    wait "${worker_ack_process_crash_launcher_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${source_ack_crash_launcher_pid}" ]]; then
    if [[ -s "${source_ack_crash_ready_file}" ]]; then
      source_ack_crash_java_pid="$(<"${source_ack_crash_ready_file}")"
      kill -KILL "${source_ack_crash_java_pid}" >/dev/null 2>&1 || true
    fi
    wait "${source_ack_crash_launcher_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${broker_tcp_proxy_pid}" ]]; then
    touch "${broker_tcp_stop_file}" >/dev/null 2>&1 || true
    wait "${broker_tcp_proxy_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${half_open_proxy_pid}" ]]; then
    touch "${half_open_stop_file}" >/dev/null 2>&1 || true
    wait "${half_open_proxy_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${offset_commit_proxy_pid}" ]]; then
    touch "${offset_commit_proxy_stop_file}" >/dev/null 2>&1 || true
    wait "${offset_commit_proxy_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${half_open_worker_pid}" ]]; then
    kill "${half_open_worker_pid}" >/dev/null 2>&1 || true
    wait "${half_open_worker_pid}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${k2_failover_pid}" ]]; then
    kill "${k2_failover_pid}" >/dev/null 2>&1 || true
    wait "${k2_failover_pid}" >/dev/null 2>&1 || true
  fi
  if [[ "${pulsar_target_native_only}" == "1" || "${pulsar_target_managed_recovery_only}" == "1" ]]; then
    "${oxia_compose[@]}" down --volumes --remove-orphans --rmi local >/dev/null 2>&1 || true
  fi
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  docker image rm "${image}" >/dev/null 2>&1 || true
  if [[ "${with_oxia}" == "1" || "${target_native_recovery_only}" == "1" \
     || "${target_baseline_reclaim_only}" == "1" || "${target_legacy_catalog_only}" == "1" ]]; then
    "${oxia_compose[@]}" down --volumes --remove-orphans --rmi local >/dev/null 2>&1 || true
  fi
  rm -rf "${image_context}"
  rm -rf "${route_failover_dir}"
  rm -rf "${k2_failover_dir}"
  rm -rf "${process_crash_dir}"
  rm -rf "${worker_process_crash_dir}"
  rm -rf "${worker_ack_process_crash_dir}"
  rm -rf "${leader_placement_dir}"
  rm -rf "${broker_tcp_cut_dir}"
  rm -rf "${half_open_dir}"
  rm -rf "${offset_commit_proxy_dir}"
  rm -rf "${source_ack_crash_dir}"
}
trap cleanup EXIT INT TERM

require_clean_kafka_checkout() {
  test -z "$(git -C "${kafka_dir}" status --porcelain)"
}

wait_for_broker() {
  local service="$1"
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if "${compose[@]}" exec -T "${service}" bash -c \
        "echo > /dev/tcp/${service}/19092" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Kafka did not become ready: ${bootstrap}" >&2
  "${compose[@]}" ps >&2 || true
  "${compose[@]}" logs >&2 || true
  return 1
}

start_oxia() {
  test -d "${oxia_checkout}"
  test -s "${oxia_checkout}/Dockerfile"
  export NEREUS_DELAY_OXIA_CHECKOUT="${oxia_checkout}"
  export NEREUS_DELAY_OXIA_E2E_PORT="${oxia_port}"
  echo "Oxia checkout: $(git -C "${oxia_checkout}" rev-parse HEAD)"
  echo "Oxia Compose project: ${oxia_compose_project}"
  echo "Oxia endpoint: ${oxia_endpoint}"
  "${oxia_compose[@]}" up --build --detach
  local ready=0
  for attempt in $(seq 1 60); do
    if "${oxia_compose[@]}" exec --no-TTY oxia oxia health --host 127.0.0.1 --port 6648 --timeout 2s \
        >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [[ "${ready}" != "1" ]]; then
    "${oxia_compose[@]}" logs oxia >&2 || true
    echo "Oxia did not become healthy" >&2
    return 1
  fi
}

run_worker_smoke() {
  local bootstrap_server="$1"
  local worker_topic_base="$2"
  local worker_mode="${3:-run}"
  local destination_topic="${4-${worker_destination_topic}}"
  local worker_command=(./gradlew runRealKafkaWorkerSmoke
    "-PkafkaClientJar=${client_jar}"
    "-PkafkaBootstrap=${bootstrap_server}"
    "-PkafkaWorkerTopic=${worker_topic_base}"
    "-PkafkaWorkerMode=${worker_mode}")
  if [[ -n "${destination_topic}" ]]; then
    worker_command+=("-PkafkaWorkerDestinationTopic=${destination_topic}")
  fi
  if [[ "${with_oxia}" == "1" ]]; then
    NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" \
    NEREUS_DELAY_OXIA_NAMESPACE=default \
    GRADLE_USER_HOME="${gradle_user_home}" "${worker_command[@]}" \
      --no-daemon --console=plain
  else
    GRADLE_USER_HOME="${gradle_user_home}" "${worker_command[@]}" \
      --no-daemon --console=plain
  fi
}

run_broker_recovery_state_smoke() {
  local bootstrap_server="$1"
  local recovery_topic="$2"
  local phase="$3"
  local cell="$4"
  local state_dump_dir="$5"
  if [[ -z "${state_dump_dir}" ]]; then
    return 0
  fi
  NEREUS_DELAY_KAFKA_BROKER_RECOVERY_STATE_CELL="${cell}" \
  NEREUS_DELAY_KAFKA_BROKER_RECOVERY_STATE_PHASE="${phase}" \
  NEREUS_DELAY_KAFKA_BROKER_RECOVERY_STATE_DUMP_DIR="${state_dump_dir}" \
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaBrokerRecoveryStateSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_server}" \
    "-PkafkaBrokerRecoveryTopic=${recovery_topic}" \
    --no-daemon --console=plain
}

run_broker_process_crash_state_smoke() {
  run_broker_recovery_state_smoke "$1" "$2" "$3" "kafka-broker-process-crash" \
    "${broker_process_crash_state_dump_dir}"
}

start_broker_tcp_fault_proxy() {
  rm -f "${broker_tcp_ready_file}" "${broker_tcp_ack_file}" "${broker_tcp_pre_cut_file}" \
    "${broker_tcp_post_cut_file}" "${broker_tcp_post_cut_handoff_file}" "${broker_tcp_stop_file}"
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTcpFaultProxy \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaProxyListenPort=${broker_1_port}" \
    "-PkafkaProxyTargetHost=127.0.0.1" \
    "-PkafkaProxyTargetPort=${broker_1_bind_port}" \
    "-PkafkaProxyPostCutTargetHost=127.0.0.1" \
    "-PkafkaProxyPostCutTargetPort=${broker_2_port}" \
    "-PkafkaProxyCutFile=${broker_tcp_cut_file}" \
    "-PkafkaProxyReleaseFile=${broker_tcp_release_file}" \
    "-PkafkaProxyStopFile=${broker_tcp_stop_file}" \
    "-PkafkaProxyReadyFile=${broker_tcp_ready_file}" \
    "-PkafkaProxyCutAckFile=${broker_tcp_ack_file}" \
    "-PkafkaProxyPreCutFile=${broker_tcp_pre_cut_file}" \
    "-PkafkaProxyPostCutFile=${broker_tcp_post_cut_file}" \
    "-PkafkaProxyPostCutHandoffFile=${broker_tcp_post_cut_handoff_file}" \
    --no-daemon --console=plain >"${broker_tcp_cut_log}" 2>&1 &
  broker_tcp_proxy_pid=$!
  local deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if [[ -f "${broker_tcp_ready_file}" ]]; then
      return 0
    fi
    if ! kill -0 "${broker_tcp_proxy_pid}" >/dev/null 2>&1; then
      cat "${broker_tcp_cut_log}" >&2
      echo "Kafka raw TCP fault proxy exited before readiness" >&2
      return 1
    fi
    sleep 1
  done
  cat "${broker_tcp_cut_log}" >&2
  echo "Kafka raw TCP fault proxy did not become ready" >&2
  return 1
}

start_half_open_proxy() {
  rm -f "${half_open_ready_file}" "${half_open_ack_file}" "${half_open_release_observed_file}" \
    "${half_open_post_release_file}" "${half_open_stop_file}"
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaHalfOpenProxy \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaHalfOpenListenPort=${broker_1_port}" \
    "-PkafkaHalfOpenTargetHost=127.0.0.1" \
    "-PkafkaHalfOpenTargetPort=${broker_1_bind_port}" \
    "-PkafkaHalfOpenHoldFile=${half_open_hold_file}" \
    "-PkafkaHalfOpenReleaseFile=${half_open_release_file}" \
    "-PkafkaHalfOpenStopFile=${half_open_stop_file}" \
    "-PkafkaHalfOpenReadyFile=${half_open_ready_file}" \
    "-PkafkaHalfOpenAckFile=${half_open_ack_file}" \
    "-PkafkaHalfOpenReleaseObservedFile=${half_open_release_observed_file}" \
    "-PkafkaHalfOpenPostReleaseFile=${half_open_post_release_file}" \
    "-PkafkaHalfOpenChannelDeadlineMs=${half_open_channel_deadline_ms}" \
    --no-daemon --console=plain >"${half_open_log}" 2>&1 &
  half_open_proxy_pid=$!
  local deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if [[ -f "${half_open_ready_file}" ]]; then
      return 0
    fi
    if ! kill -0 "${half_open_proxy_pid}" >/dev/null 2>&1; then
      cat "${half_open_log}" >&2
      echo "Kafka half-open proxy exited before readiness" >&2
      return 1
    fi
    sleep 1
  done
  cat "${half_open_log}" >&2
  echo "Kafka half-open proxy did not become ready" >&2
  return 1
}

start_offset_commit_response_loss_proxy() {
  rm -f "${offset_commit_proxy_ready_file}" "${offset_commit_proxy_dropped_file}" \
    "${offset_commit_proxy_stop_file}" "${offset_commit_proxy_release_file}"
  touch "${offset_commit_proxy_hold_file}"
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaOffsetCommitResponseLossProxy \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaOffsetCommitProxyListen1=${broker_1_port}" \
    "-PkafkaOffsetCommitProxyListen2=${broker_2_port}" \
    "-PkafkaOffsetCommitProxyListen3=${broker_3_port}" \
    "-PkafkaOffsetCommitProxyTarget1=${broker_1_bind_port}" \
    "-PkafkaOffsetCommitProxyTarget2=${broker_2_bind_port}" \
    "-PkafkaOffsetCommitProxyTarget3=${broker_3_bind_port}" \
    "-PkafkaOffsetCommitProxyHoldFile=${offset_commit_proxy_hold_file}" \
    "-PkafkaOffsetCommitProxyReleaseFile=${offset_commit_proxy_release_file}" \
    "-PkafkaOffsetCommitProxyStopFile=${offset_commit_proxy_stop_file}" \
    "-PkafkaOffsetCommitProxyReadyFile=${offset_commit_proxy_ready_file}" \
    "-PkafkaOffsetCommitProxyDroppedFile=${offset_commit_proxy_dropped_file}" \
    --no-daemon --console=plain >"${offset_commit_proxy_log}" 2>&1 &
  offset_commit_proxy_pid=$!
  local deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if [[ -f "${offset_commit_proxy_ready_file}" ]]; then
      return 0
    fi
    if ! kill -0 "${offset_commit_proxy_pid}" >/dev/null 2>&1; then
      cat "${offset_commit_proxy_log}" >&2
      echo "Kafka OffsetCommit response-loss proxy exited before readiness" >&2
      return 1
    fi
    sleep 1
  done
  cat "${offset_commit_proxy_log}" >&2
  echo "Kafka OffsetCommit response-loss proxy did not become ready" >&2
  return 1
}

run_target_expiry_network_response_loss_smoke() {
  local topic_suffix="$1"
  local scenario="$2"
  start_offset_commit_response_loss_proxy
  rm -f "${offset_commit_proxy_hold_file}"
  local target_expiry_source_command=(./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-${topic_suffix}" \
    -PkafkaTargetAckMode=network-expiry-response-loss \
    "-PkafkaTargetAckHoldFile=${offset_commit_proxy_hold_file}" \
    "-PkafkaTargetAckReleaseFile=${offset_commit_proxy_release_file}" \
    "-PkafkaTargetAckDroppedFile=${offset_commit_proxy_dropped_file}" \
    "-PkafkaTargetScenario=${scenario}")
  if [[ "${with_oxia}" == "1" ]]; then
    NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" \
    NEREUS_DELAY_OXIA_NAMESPACE=default \
    NEREUS_DELAY_TARGET_SOURCE_OWNER_OXIA=1 \
    GRADLE_USER_HOME="${gradle_user_home}" "${target_expiry_source_command[@]}" \
      --no-daemon --console=plain
  else
    GRADLE_USER_HOME="${gradle_user_home}" "${target_expiry_source_command[@]}" \
      --no-daemon --console=plain
  fi
  if ! rg -q 'apiKey=8 .*brokerResponseReceived=true forwarded=false' \
      "${offset_commit_proxy_dropped_file}"; then
    cat "${offset_commit_proxy_log}" >&2
    cat "${offset_commit_proxy_dropped_file}" >&2 || true
    echo "Kafka Target expiry ACK path did not record a real Broker response drop" >&2
    exit 1
  fi
  touch "${offset_commit_proxy_stop_file}"
  if ! wait "${offset_commit_proxy_pid}"; then
    cat "${offset_commit_proxy_log}" >&2
    echo "Kafka Target expiry OffsetCommit response-loss proxy exited unsuccessfully" >&2
    exit 1
  fi
  offset_commit_proxy_pid=""
  cat "${offset_commit_proxy_log}"
}

probe_broker_tcp_pre_cut_forward() {
  local deadline=$((SECONDS + 10))
  while (( SECONDS < deadline )); do
    # Establish a deterministic pre-cut relay receipt before the Worker smoke;
    # Kafka may otherwise choose Broker 2 or Broker 3 from the bootstrap list.
    (echo > "/dev/tcp/127.0.0.1/${broker_1_port}") >/dev/null 2>&1 || true
    if [[ -s "${broker_tcp_pre_cut_file}" ]]; then
      return 0
    fi
    sleep 1
  done
  cat "${broker_tcp_cut_log}" >&2
  echo "Kafka raw TCP fault proxy did not forward the deterministic pre-cut endpoint probe" >&2
  return 1
}

probe_broker_tcp_cut_rejection() {
  local deadline=$((SECONDS + 10))
  while (( SECONDS < deadline )); do
    # The Worker must still exercise the real recovery path below. This probe
    # only makes the transport fault receipt deterministic instead of relying
    # on Kafka's bootstrap-server selection order to open Broker-1 first.
    (echo > "/dev/tcp/127.0.0.1/${broker_1_port}") >/dev/null 2>&1 || true
    if [[ -s "${broker_tcp_post_cut_file}" ]]; then
      return 0
    fi
    sleep 1
  done
  cat "${broker_tcp_cut_log}" >&2
  echo "Kafka raw TCP fault proxy did not reject the deterministic post-cut endpoint probe" >&2
  return 1
}

run_mutation_worker_smoke() {
  local bootstrap_server="$1"
  if [[ "${with_oxia}" == "1" ]]; then
    NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" \
    NEREUS_DELAY_OXIA_NAMESPACE=default \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaMutationWorkerSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_server}" \
      -PkafkaMutationWorkerTopic="${mutation_worker_topic}" \
      --no-daemon --console=plain
  else
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaMutationWorkerSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_server}" \
      -PkafkaMutationWorkerTopic="${mutation_worker_topic}" \
      --no-daemon --console=plain
  fi
}

run_route_worker_smoke() {
  local bootstrap_server="$1"
  if [[ "${with_oxia}" != "1" ]]; then
    return 0
  fi
  local route_command=(./gradlew runRealKafkaRouteWorkerSmoke
    "-PkafkaClientJar=${client_jar}"
    "-PkafkaBootstrap=${bootstrap_server}"
    "-PkafkaRouteWorkerTopic=${route_worker_topic}"
    --no-daemon --console=plain)
  if [[ "${route_failover}" != "1" ]]; then
    NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" \
    NEREUS_DELAY_OXIA_NAMESPACE=default \
    GRADLE_USER_HOME="${gradle_user_home}" "${route_command[@]}"
    return 0
  fi

  NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" \
  NEREUS_DELAY_OXIA_NAMESPACE=default \
  GRADLE_USER_HOME="${gradle_user_home}" \
  NEREUS_DELAY_KAFKA_ROUTE_FAILOVER_GATE="${route_failover_gate}" \
    "${route_command[@]}" >"${route_failover_log}" 2>&1 &
  local route_pid=$!
  local deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if rg -F --quiet "Kafka Route Worker ready for accepted-route failover" "${route_failover_log}"; then
      break
    fi
    if ! kill -0 "${route_pid}" >/dev/null 2>&1; then
      wait "${route_pid}" || true
      cat "${route_failover_log}" >&2
      return 1
    fi
    sleep 1
  done
  if ! rg -F --quiet "Kafka Route Worker ready for accepted-route failover" "${route_failover_log}"; then
    echo "Kafka Route Worker did not reach the accepted-route failover gate" >&2
    cat "${route_failover_log}" >&2
    return 1
  fi
  "${compose[@]}" stop kafka-1
  wait_for_broker kafka-2
  touch "${route_failover_gate}"
  wait "${route_pid}"
  "${compose[@]}" start kafka-1
  wait_for_broker kafka-1
  sleep 10
  cat "${route_failover_log}"
}

run_k2_smoke() {
  local bootstrap_server="$1"
  local k2_command=(./gradlew runRealKafkaK2Smoke
    "-PkafkaClientJar=${client_jar}"
    "-PkafkaBootstrap=${bootstrap_server}"
    "-PkafkaTargetTopic=${k2_target_topic}"
    "-PkafkaReceiptTopic=${k2_receipt_topic}"
    --no-daemon --console=plain)
  if [[ "${k2_response_loss}" == "1" ]]; then
    NEREUS_DELAY_KAFKA_K2_COMMITTED_RESPONSE_LOSS=1 \
    GRADLE_USER_HOME="${gradle_user_home}" "${k2_command[@]}"
    return 0
  fi
  if [[ "${k2_failover}" != "1" ]]; then
    GRADLE_USER_HOME="${gradle_user_home}" "${k2_command[@]}"
    return 0
  fi

  rm -f "${k2_failover_gate}" "${k2_failover_ready}" "${k2_failover_log}"
  NEREUS_DELAY_KAFKA_K2_COMMIT_GATE="${k2_failover_gate}" \
  NEREUS_DELAY_KAFKA_K2_COMMIT_READY="${k2_failover_ready}" \
  GRADLE_USER_HOME="${gradle_user_home}" "${k2_command[@]}" >"${k2_failover_log}" 2>&1 &
  k2_failover_pid=$!
  source_ack_crash_deadline=$((SECONDS + 180))
  while (( SECONDS < source_ack_crash_deadline )); do
    if [[ -f "${k2_failover_ready}" ]]; then
      break
    fi
    if ! kill -0 "${k2_failover_pid}" >/dev/null 2>&1; then
      if wait "${k2_failover_pid}"; then
        :
      else
        cat "${k2_failover_log}" >&2
        k2_failover_pid=""
        return 1
      fi
      cat "${k2_failover_log}" >&2
      k2_failover_pid=""
      return 1
    fi
    sleep 1
  done
  if [[ ! -f "${k2_failover_ready}" ]]; then
    echo "Kafka K2 smoke did not reach the broker failover gate" >&2
    cat "${k2_failover_log}" >&2
    return 1
  fi

  "${compose[@]}" stop kafka-1
  wait_for_broker kafka-2
  touch "${k2_failover_gate}"
  local k2_status=0
  if wait "${k2_failover_pid}"; then
    :
  else
    k2_status=$?
  fi
  k2_failover_pid=""
  "${compose[@]}" start kafka-1
  wait_for_broker kafka-1
  sleep 10
  cat "${k2_failover_log}"
  return "${k2_status}"
}

cd "${delay_dir}"
require_clean_kafka_checkout
test -s "${client_jar}"
test -s "${kafka_dir}/core/build/libs/kafka_2.13-4.4.0-SNAPSHOT.jar"
test -s "${kafka_dir}/core/build/dependant-libs-2.13.18/kafka-server-4.4.0-SNAPSHOT.jar"
test -x "${delay_dir}/gradlew"

mkdir -p "${image_context}/core" "${image_context}/clients"
cp -R "${kafka_dir}/bin" "${image_context}/bin"
cp -R "${kafka_dir}/config" "${image_context}/config"
cp -R "${kafka_dir}/core/build" "${image_context}/core/build"
cp -R "${kafka_dir}/clients/build" "${image_context}/clients/build"
cp "${script_dir}/Dockerfile.kafka-k1" "${image_context}/Dockerfile"
cp "${script_dir}/kafka-k1-entrypoint.sh" "${image_context}/kafka-k1-entrypoint.sh"
docker build --pull=false -t "${image}" "${image_context}"
image_digest="$(docker image inspect "${image}" --format '{{.Id}}')"

export KAFKA_CLUSTER_ID="${cluster_id}"
export KAFKA_K1_IMAGE="${image}"
export KAFKA_BROKER_1_PORT="${broker_1_port}"
export KAFKA_BROKER_1_BIND_PORT="${broker_1_bind_port}"
export KAFKA_BROKER_2_PORT="${broker_2_port}"
export KAFKA_BROKER_2_BIND_PORT="${broker_2_bind_port}"
export KAFKA_BROKER_3_PORT="${broker_3_port}"
export KAFKA_BROKER_3_BIND_PORT="${broker_3_bind_port}"
if [[ "${retention_floor_only}" == "1" ]]; then
  export KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS=1000
fi

echo "K1 checkout: $(git -C "${kafka_dir}" rev-parse HEAD)"
echo "K1 client jar: ${client_jar}"
echo "K1 client SHA256: $(shasum -a 256 "${client_jar}" | awk '{print $1}')"
echo "K1 broker image ID: ${image_digest}"
echo "Compose project: ${compose_project}"
echo "Broker advertised ports: ${broker_1_port},${broker_2_port},${broker_3_port}"
echo "Broker bind ports: ${broker_1_bind_port},${broker_2_bind_port},${broker_3_bind_port}"

"${compose[@]}" up -d
if [[ "${b6_legacy_replay_only}" == "1" ]]; then
  wait_for_broker kafka-1
  wait_for_broker kafka-2
  wait_for_broker kafka-3
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaSourceTopic=${source_topic}-b6-legacy-replay" \
    --no-daemon --console=plain
  echo "Kafka B6 legacy checkpoint exact-cut replay passed against the locked three-Broker K1 fixture."
  exit 0
fi
if [[ "${broker_tcp_cut_only}" == "1" ]]; then
  start_broker_tcp_fault_proxy
fi
if [[ "${half_open_only}" == "1" ]]; then
  start_half_open_proxy
fi
wait_for_broker kafka-1
wait_for_broker kafka-2
wait_for_broker kafka-3

if [[ "${pulsar_target_native_only}" == "1" ]]; then
  test "$(git -C "${kafka_dir}" rev-parse HEAD)" = 20b6810994057a8afaf173fc300c65ca514b3479
  test "$(git -C "${oxia_checkout}" rev-parse HEAD)" = 37a17bef17202d5fd6e23282da5fd26d94865484
  test -z "$(git -C "${oxia_checkout}" status --porcelain)"
  start_oxia
  kafka_network="${compose_project}_default"
  docker network connect --alias target-native-oxia "${kafka_network}" "$("${oxia_compose[@]}" ps -q oxia)"
  env NEREUS_DELAY_PULSAR_TARGET_NATIVE_ONLY=1 \
    "NEREUS_DELAY_P1_MTLS_NETWORK=${kafka_network}" \
    NEREUS_DELAY_P1_MTLS_OXIA=target-native-oxia:6648 \
    NEREUS_DELAY_KAFKA_BOOTSTRAP=kafka-1:19092,kafka-2:19092,kafka-3:19092 \
    "NEREUS_DELAY_KAFKA_SOURCE_TOPIC=${source_topic}-target-native-positive-source" \
    "NEREUS_DELAY_KAFKA_TARGET_TOPIC=${source_topic}-target-native-positive-unused" \
    "NEREUS_DELAY_KAFKA_CLIENT_JAR=${client_jar}" "GRADLE_USER_HOME=${gradle_user_home}" \
    "${script_dir}/run-pulsar-target-mtls-e2e.sh"
  exit 0
fi

if [[ "${pulsar_target_managed_recovery_only}" == "1" ]]; then
  test "$(git -C "${kafka_dir}" rev-parse HEAD)" = 20b6810994057a8afaf173fc300c65ca514b3479
  test "$(git -C "${oxia_checkout}" rev-parse HEAD)" = 37a17bef17202d5fd6e23282da5fd26d94865484
  test -z "$(git -C "${oxia_checkout}" status --porcelain)"
  start_oxia
  env NEREUS_DELAY_PULSAR_TARGET_MANAGED_RECOVERY_ONLY=1 \
    "NEREUS_DELAY_OXIA_ENDPOINT=${oxia_endpoint}" NEREUS_DELAY_OXIA_NAMESPACE=default \
    "NEREUS_DELAY_KAFKA_BOOTSTRAP=${bootstrap_all}" \
    "NEREUS_DELAY_KAFKA_SOURCE_TOPIC=${source_topic}-target-managed-recovery-source" \
    "NEREUS_DELAY_KAFKA_TARGET_TOPIC=${source_topic}-target-managed-recovery-unused" \
    "NEREUS_DELAY_KAFKA_CLIENT_JAR=${client_jar}" \
    "NEREUS_DELAY_PULSAR_GRADLE_USER_HOME=${NEREUS_DELAY_PULSAR_GRADLE_USER_HOME:-${gradle_user_home}}" \
    "${script_dir}/run-pulsar-real-client-e2e.sh"
  exit 0
fi

if [[ "${pulsar_target_managed_unknown_only}" == "1" ]]; then
  env NEREUS_DELAY_PULSAR_TARGET_MANAGED_UNKNOWN_ONLY=1 \
    "NEREUS_DELAY_KAFKA_BOOTSTRAP=${bootstrap_all}" \
    "NEREUS_DELAY_KAFKA_SOURCE_TOPIC=${source_topic}-target-managed-unknown-source" \
    "NEREUS_DELAY_KAFKA_TARGET_TOPIC=${source_topic}-target-managed-unknown-target" \
    "NEREUS_DELAY_KAFKA_CLIENT_JAR=${client_jar}" \
    "NEREUS_DELAY_PULSAR_GRADLE_USER_HOME=${NEREUS_DELAY_PULSAR_GRADLE_USER_HOME:-${gradle_user_home}}" \
    "${script_dir}/run-pulsar-real-client-e2e.sh"
  echo "Target Managed Pulsar UNKNOWN E2E passed against the locked three-Broker Kafka and P1 fixtures."
  exit 0
fi

if [[ "${pulsar_target_managed_completion_only}" == "1" ]]; then
  env NEREUS_DELAY_PULSAR_TARGET_MANAGED_COMPLETION_ONLY=1 \
    "NEREUS_DELAY_KAFKA_BOOTSTRAP=${bootstrap_all}" \
    "NEREUS_DELAY_KAFKA_SOURCE_TOPIC=${source_topic}-target-managed-completion-source" \
    "NEREUS_DELAY_KAFKA_TARGET_TOPIC=${source_topic}-target-managed-completion-target" \
    "NEREUS_DELAY_KAFKA_CLIENT_JAR=${client_jar}" \
    "NEREUS_DELAY_PULSAR_GRADLE_USER_HOME=${NEREUS_DELAY_PULSAR_GRADLE_USER_HOME:-${gradle_user_home}}" \
    "${script_dir}/run-pulsar-real-client-e2e.sh"
  echo "Target Managed Pulsar completion E2E passed against the locked three-Broker Kafka and P1 fixtures."
  exit 0
fi

if [[ "${pulsar_target_baseline_publication_only}" == "1" ]]; then
  env NEREUS_DELAY_PULSAR_TARGET_BASELINE_PUBLICATION_ONLY=1 \
    "NEREUS_DELAY_KAFKA_BOOTSTRAP=${bootstrap_all}" \
    "NEREUS_DELAY_KAFKA_SOURCE_TOPIC=${source_topic}-target-baseline-pulsar-source" \
    "NEREUS_DELAY_KAFKA_TARGET_TOPIC=${source_topic}-target-baseline-pulsar-target" \
    "NEREUS_DELAY_KAFKA_CLIENT_JAR=${client_jar}" \
    "NEREUS_DELAY_PULSAR_GRADLE_USER_HOME=${NEREUS_DELAY_PULSAR_GRADLE_USER_HOME:-${gradle_user_home}}" \
    "${script_dir}/run-pulsar-real-client-e2e.sh"
  echo "Target BASELINE Pulsar publication E2E passed against the locked three-Broker Kafka and P1 fixtures."
  exit 0
fi

if [[ "${target_native_recovery_only}" == "1" || "${target_baseline_reclaim_only}" == "1" \
   || "${target_legacy_catalog_only}" == "1" ]]; then
  if [[ "${target_legacy_catalog_only}" == "1" ]]; then
    test "$(git -C "${kafka_dir}" rev-parse HEAD)" = 20b6810994057a8afaf173fc300c65ca514b3479
    test "$(git -C "${oxia_checkout}" rev-parse HEAD)" = 37a17bef17202d5fd6e23282da5fd26d94865484
    test -z "$(git -C "${oxia_checkout}" status --porcelain)"
    target_test="TargetKafkaLegacyCatalogUpgradeRealTest"
    target_source_suffix="target-k2-legacy-catalog-source"
    target_destination_suffix="target-k2-legacy-catalog-target"
  elif [[ "${target_baseline_reclaim_only}" == "1" ]]; then
    target_test="TargetBaselineCheckpointRealKafkaTest.completedBaselineBudgetBindsManagedFloorAndPin"
    target_source_suffix="target-baseline-reclaim-source"
    target_destination_suffix="target-baseline-reclaim-destination"
  else
    target_test="TargetNativeRecoveryRealKafkaTest"
    target_source_suffix="target-native-recovery-source"
    target_destination_suffix="target-native-recovery-unused"
  fi
  start_oxia
  if [[ "${NEREUS_DELAY_K2_VERIFY_V6:-0}" == "1" ]]; then
    GRADLE_USER_HOME="${gradle_user_home}" \
      "${script_dir}/run-kafka-target-v6-linux-test.sh" \
      "${image}" "${compose_project}_default" "$("${oxia_compose[@]}" ps -q oxia)" "${client_jar}" \
      "${source_topic}-${target_source_suffix}" "${source_topic}-${target_destination_suffix}"
    exit 0
  fi
  NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" NEREUS_DELAY_OXIA_NAMESPACE=default \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew \
    --init-script "${script_dir}/target-baseline-publication.gradle" testRealKafkaTargetPublication \
    --tests "com.nereusstream.delay.runtime.${target_test}" \
    "-PkafkaClientJar=${client_jar}" "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaSourceTopic=${source_topic}-${target_source_suffix}" \
    "-PkafkaTargetTopic=${source_topic}-${target_destination_suffix}" \
    --no-daemon --console=plain --max-workers=1
  echo "${target_test} passed with real Kafka and Oxia."
  exit 0
fi

if [[ "${target_checkpoint_only}" == "1" ]]; then
  env "NEREUS_DELAY_KAFKA_TARGET_BASELINE_CHECKPOINT_ONLY=${target_baseline_checkpoint_only}" \
    "NEREUS_DELAY_KAFKA_TARGET_NATIVE_CHECKPOINT_ONLY=${target_native_checkpoint_only}" \
    "NEREUS_DELAY_KAFKA_BOOTSTRAP=${bootstrap_all}" \
    "NEREUS_DELAY_KAFKA_SOURCE_TOPIC=${source_topic}-target-baseline-checkpoint-source" \
    "NEREUS_DELAY_KAFKA_TARGET_TOPIC=${source_topic}-target-baseline-checkpoint-target" \
    "NEREUS_DELAY_KAFKA_CLIENT_JAR=${client_jar}" \
    "NEREUS_DELAY_OXIA_CHECKOUT=${NEREUS_DELAY_OXIA_CHECKOUT:-${oxia_checkout}}" \
    "NEREUS_DELAY_E2E_GRADLE_USER_HOME=${NEREUS_DELAY_E2E_GRADLE_USER_HOME:-${gradle_user_home}}" \
    "${script_dir}/run-oxia-minio-checkpoint-e2e.sh"
  echo "Target checkpoint E2E passed against the locked three-Broker Kafka, Oxia and MinIO fixtures."
  exit 0
fi

if [[ "${target_baseline_publication_only}" == "1" ]]; then
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew \
    --init-script "${script_dir}/target-baseline-publication.gradle" testRealKafkaTargetPublication \
    --tests com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest \
    "-PkafkaClientJar=${client_jar}" "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaSourceTopic=${source_topic}-target-baseline-source" \
    "-PkafkaTargetTopic=${source_topic}-target-baseline-target" \
    --no-daemon --console=plain --max-workers=1
  echo "Target BASELINE publication E2E passed: actual Source Admission, guarded SEND and Source Outcome."
  exit 0
fi

if [[ "${source_ack_process_crash_only}" == "1" ]]; then
  if [[ "${with_oxia}" == "1" ]]; then
    start_oxia
    export NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}"
    export NEREUS_DELAY_OXIA_NAMESPACE=default
  fi
  start_offset_commit_response_loss_proxy
  target_worker_source_topic="${KAFKA_DELAY_TARGET_WORKER_SOURCE_TOPIC:-${source_topic}-target-worker-process-crash}"
  rm -f "${source_ack_crash_state_file}" "${source_ack_crash_ready_file}"
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}" \
    -PkafkaTargetAckMode=network-response-loss-process-crash \
    -PkafkaTargetAckCrashPhase=prepare \
    "-PkafkaTargetAckHoldFile=${offset_commit_proxy_hold_file}" \
    "-PkafkaTargetAckReleaseFile=${offset_commit_proxy_release_file}" \
    "-PkafkaTargetAckDroppedFile=${offset_commit_proxy_dropped_file}" \
    "-PkafkaTargetAckStateFile=${source_ack_crash_state_file}" \
    "-PkafkaTargetAckStoreRoot=${source_ack_crash_store_root}" \
    "-PkafkaTargetAckReadyFile=${source_ack_crash_ready_file}" \
    --no-daemon --console=plain >"${source_ack_crash_log}" 2>&1 &
  source_ack_crash_launcher_pid=$!
  source_ack_crash_deadline=$((SECONDS + 180))
  while (( SECONDS < source_ack_crash_deadline )); do
    if [[ -s "${source_ack_crash_ready_file}" ]]; then
      break
    fi
    if ! kill -0 "${source_ack_crash_launcher_pid}" >/dev/null 2>&1; then
      cat "${source_ack_crash_log}" >&2
      echo "Kafka Target source ACK process-crash JVM exited before its ACK_UNKNOWN cut" >&2
      exit 1
    fi
    sleep 1
  done
  if [[ ! -s "${source_ack_crash_ready_file}" || ! -s "${source_ack_crash_state_file}" ]]; then
    cat "${source_ack_crash_log}" >&2
    echo "Kafka Target source ACK process-crash JVM did not publish durable recovery state" >&2
    exit 1
  fi
  source_ack_crash_java_pid="$(<"${source_ack_crash_ready_file}")"
  if ! [[ "${source_ack_crash_java_pid}" =~ ^[1-9][0-9]*$ ]] \
      || ! kill -0 "${source_ack_crash_java_pid}" >/dev/null 2>&1 \
      || ! rg -F --quiet "Kafka Target source process-crash cut reached" "${source_ack_crash_log}"; then
    cat "${source_ack_crash_log}" >&2
    echo "Kafka Target source ACK crash cut lacks a live JVM or ACK_UNKNOWN receipt" >&2
    exit 1
  fi
  rg -F "Kafka Target source process-crash cut reached" "${source_ack_crash_log}"
  kill -KILL "${source_ack_crash_java_pid}"
  set +e
  wait "${source_ack_crash_launcher_pid}"
  source_ack_crash_status=$?
  set -e
  source_ack_crash_launcher_pid=""
  if [[ "${source_ack_crash_status}" == "0" ]]; then
    cat "${source_ack_crash_log}" >&2
    echo "Kafka Target source ACK JVM unexpectedly returned success after SIGKILL" >&2
    exit 1
  fi
  touch "${offset_commit_proxy_release_file}"
  if ! rg -q 'apiKey=8 .*brokerResponseReceived=true forwarded=false' \
      "${offset_commit_proxy_dropped_file}"; then
    cat "${offset_commit_proxy_dropped_file}" >&2 || true
    echo "Kafka Target source ACK process-crash path did not record a Broker response drop" >&2
    exit 1
  fi
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}" \
    -PkafkaTargetAckMode=network-response-loss-process-crash \
    -PkafkaTargetAckCrashPhase=resume \
    "-PkafkaTargetAckHoldFile=${offset_commit_proxy_hold_file}" \
    "-PkafkaTargetAckReleaseFile=${offset_commit_proxy_release_file}" \
    "-PkafkaTargetAckDroppedFile=${offset_commit_proxy_dropped_file}" \
    "-PkafkaTargetAckStateFile=${source_ack_crash_state_file}" \
    "-PkafkaTargetAckStoreRoot=${source_ack_crash_store_root}" \
    "-PkafkaTargetAckReadyFile=${source_ack_crash_ready_file}" \
    --no-daemon --console=plain >"${source_ack_crash_resume_log}" 2>&1
  rg -F --quiet "Kafka Target source process-crash recovery passed" "${source_ack_crash_resume_log}" \
    || { cat "${source_ack_crash_resume_log}" >&2; exit 1; }
  cat "${source_ack_crash_resume_log}"
  touch "${offset_commit_proxy_stop_file}"
  if ! wait "${offset_commit_proxy_pid}"; then
    cat "${offset_commit_proxy_log}" >&2
    echo "Kafka OffsetCommit response-loss proxy exited unsuccessfully" >&2
    exit 1
  fi
  offset_commit_proxy_pid=""
  cat "${offset_commit_proxy_log}"
  echo "Kafka Target source ACK network-loss/process-crash recovery E2E passed: the first JVM was SIGKILLed at ACK_UNKNOWN after Broker offset 2; a fresh JVM reopened RocksDB, advanced the Owner epoch, replayed the exact command, and ACKed offset 2."
  exit 0
fi

if [[ "${source_ack_network_loss_only}" == "1" ]]; then
  if [[ "${with_oxia}" == "1" ]]; then
    start_oxia
  fi
  start_offset_commit_response_loss_proxy
  target_worker_source_topic="${KAFKA_DELAY_TARGET_WORKER_SOURCE_TOPIC:-${source_topic}-target-worker}"
  target_source_command=(./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}" \
    -PkafkaTargetAckMode=network-response-loss \
    "-PkafkaTargetAckHoldFile=${offset_commit_proxy_hold_file}" \
    "-PkafkaTargetAckReleaseFile=${offset_commit_proxy_release_file}" \
    "-PkafkaTargetAckDroppedFile=${offset_commit_proxy_dropped_file}")
  if [[ "${with_oxia}" == "1" ]]; then
    NEREUS_DELAY_OXIA_ENDPOINT="${oxia_endpoint}" \
    NEREUS_DELAY_OXIA_NAMESPACE=default \
    NEREUS_DELAY_TARGET_SOURCE_OWNER_OXIA=1 \
    GRADLE_USER_HOME="${gradle_user_home}" "${target_source_command[@]}" \
      --no-daemon --console=plain
  else
    GRADLE_USER_HOME="${gradle_user_home}" "${target_source_command[@]}" \
      --no-daemon --console=plain
  fi
  if ! rg -q 'apiKey=8 .*brokerResponseReceived=true forwarded=false' \
      "${offset_commit_proxy_dropped_file}"; then
    cat "${offset_commit_proxy_log}" >&2
    cat "${offset_commit_proxy_dropped_file}" >&2 || true
    echo "Kafka OffsetCommit response-loss proxy did not record a real Broker response drop" >&2
    exit 1
  fi
  touch "${offset_commit_proxy_stop_file}"
  if ! wait "${offset_commit_proxy_pid}"; then
    cat "${offset_commit_proxy_log}" >&2
    echo "Kafka OffsetCommit response-loss proxy exited unsuccessfully" >&2
    exit 1
  fi
  offset_commit_proxy_pid=""
  cat "${offset_commit_proxy_log}"
  run_target_expiry_network_response_loss_smoke \
    expiry-network-loss target-expire-not-found-network-ack-loss
  run_target_expiry_network_response_loss_smoke \
    scheduled-expiry-network-loss target-expire-scheduled-message-network-ack-loss
  run_target_expiry_network_response_loss_smoke \
    publish-admission-network-loss target-publish-admission-network-ack-loss
  echo "Kafka Target source, missing-Message expiry, scheduled-Message expiry, and PUBLISH_ADMISSION ACK network-response-loss E2Es passed against the locked K1 Broker/client fixture."
  exit 0
fi

if [[ "${target_worker_source_only}" == "1" ]]; then
  target_worker_source_topic="${KAFKA_DELAY_TARGET_WORKER_SOURCE_TOPIC:-${source_topic}-target-worker}"
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}" \
    --no-daemon --console=plain
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-host-lifecycle" \
    -PkafkaTargetAckMode=no-injection \
    --no-daemon --console=plain
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-store-write-unknown" \
    -PkafkaTargetAckMode=store-write-response-unknown \
    --no-daemon --console=plain
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-expiry-source" \
    -PkafkaTargetScenario=target-expire-not-found \
    --no-daemon --console=plain
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-expiry-ack-loss" \
    -PkafkaTargetScenario=target-expire-not-found-ack-loss \
    --no-daemon --console=plain
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-expiry-ack-loss-reopen" \
    -PkafkaTargetScenario=target-expire-not-found-ack-loss-reopen \
    --no-daemon --console=plain
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaTargetWorkerSourceSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaTargetSourceTopic=${target_worker_source_topic}-scheduled-expiry" \
    -PkafkaTargetScenario=target-expire-scheduled-message \
    --no-daemon --console=plain
  echo "Kafka Target Worker source, Host lifecycle, Store-write UNKNOWN, missing-Message and scheduled-Message expiry, and in-process ACK response-loss recovery E2Es passed against the locked K1 Broker/client fixture."
  exit 0
fi

if [[ "${route_failover_only}" == "1" ]]; then
  start_oxia
  run_route_worker_smoke "${bootstrap_all}"
  echo "Kafka accepted-route broker failover E2E passed: Route-bound Worker applied and ACKed after broker-1 failover, then released its final checkpoint and Oxia assignment."
  exit 0
fi

if [[ "${multi_shard_only}" == "1" ]]; then
  start_oxia
  export NEREUS_DELAY_KAFKA_ROUTE_WORKER_SHARDS=2
  run_route_worker_smoke "${bootstrap_all}"
  echo "Kafka native multi-shard Worker fleet E2E passed: one signed Route covered two guarded Fetch barriers, two real Oxia Assignment/Owner Lease CAS paths admitted two native source consumers, one fair fleet applied/ACKed both partitions, and both final checkpoints/assignments were released."
  exit 0
fi

if [[ "${k2_failover_only}" == "1" ]]; then
  run_k2_smoke "${bootstrap_all}"
  echo "Kafka K2 broker failover E2E passed: target-plus-receipt transaction crossed broker-1 failover with read_committed resolution."
  exit 0
fi

if [[ "${k2_response_loss_only}" == "1" ]]; then
  run_k2_smoke "${bootstrap_all}"
  echo "Kafka K2 committed response-loss E2E passed: real EndTxn commit was followed by local response loss and exact read_committed typed receipt resolution."
  exit 0
fi

if [[ "${worker_destination_response_loss_only}" == "1" ]]; then
  if [[ "${with_oxia}" == "1" ]]; then
    start_oxia
  fi
  response_loss_worker_topic="${KAFKA_DELAY_WORKER_RESPONSE_LOSS_TOPIC:-${worker_topic}-destination-response-loss}"
  run_worker_smoke "${bootstrap_all}" "${response_loss_worker_topic}"
  echo "Kafka Worker destination response-loss E2E passed: real EndTxn response loss resolved through typed read_committed KAFKA_TRANSACTIONAL_RECEIPT evidence and the source-applied Outcome completed."
  exit 0
fi

if [[ "${source_ack_response_loss_only}" == "1" ]]; then
  if [[ "${with_oxia}" == "1" ]]; then
    start_oxia
  fi
  response_loss_source_topic="${KAFKA_DELAY_SOURCE_ACK_RESPONSE_LOSS_TOPIC:-${worker_topic}-source-ack-response-loss}"
  run_worker_smoke "${bootstrap_all}" "${response_loss_source_topic}" run ""
  echo "Kafka Worker source ACK response-loss E2E passed: real commitSync ACK response loss was retried on the same source record and the bounded Worker vertical completed."
  exit 0
fi

if [[ "${fetch_response_loss_only}" == "1" ]]; then
  fetch_response_loss_topic="${KAFKA_DELAY_FETCH_RESPONSE_LOSS_TOPIC:-${source_topic}-fetch-response-loss}"
  if [[ "${fetch_response_loss_process_crash_only}" == "1" ]]; then
    fetch_response_loss_state_dump_dir="${NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_STATE_DUMP_DIR:?state dump directory is required}"
    fetch_response_loss_group_id="${NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_GROUP_ID:-nereus-delay-fetch-loss-process-crash}"
    mkdir -p "${fetch_response_loss_state_dump_dir}"
    rm -f "${fetch_response_loss_state_dump_dir}/before-process-crash.json" \
      "${fetch_response_loss_state_dump_dir}/after-fresh-process.json"
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_PHASE=prepare \
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_STATE_DUMP_DIR="${fetch_response_loss_state_dump_dir}" \
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_GROUP_ID="${fetch_response_loss_group_id}" \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaFetchResponseLossSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_all}" \
      -PkafkaFetchResponseLossTopic="${fetch_response_loss_topic}" \
      --no-daemon --console=plain
    fetch_response_loss_route_uuid="$(jq -r '.route_uuid' "${fetch_response_loss_state_dump_dir}/before-process-crash.json")"
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_PHASE=resume \
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_STATE_DUMP_DIR="${fetch_response_loss_state_dump_dir}" \
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_GROUP_ID="${fetch_response_loss_group_id}" \
    NEREUS_DELAY_KAFKA_FETCH_RESPONSE_LOSS_ROUTE_UUID="${fetch_response_loss_route_uuid}" \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaFetchResponseLossSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_all}" \
      -PkafkaFetchResponseLossTopic="${fetch_response_loss_topic}" \
      --no-daemon --console=plain
    echo "Kafka source Fetch response-loss fresh-process recovery E2E passed: separate prepare/resume JVMs preserved the uncommitted Fetch position and LSO evidence."
  else
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaFetchResponseLossSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_all}" \
      -PkafkaFetchResponseLossTopic="${fetch_response_loss_topic}" \
      --no-daemon --console=plain
    echo "Kafka source Fetch response-loss E2E passed: real read_committed Fetch v13 response was discarded before ACK, exact source replay and LSO coverage were recovered."
  fi
  exit 0
fi

if [[ "${retention_floor_only}" == "1" ]]; then
  retention_floor_topic="${KAFKA_DELAY_RETENTION_FLOOR_TOPIC:-${source_topic}-retention-floor}"
  if [[ "${retention_floor_process_crash_only}" == "1" ]]; then
    retention_floor_state_dump_dir="${NEREUS_DELAY_KAFKA_RETENTION_FLOOR_STATE_DUMP_DIR:?state dump directory is required}"
    mkdir -p "${retention_floor_state_dump_dir}"
    rm -f "${retention_floor_state_dump_dir}/before-process-crash.json" \
      "${retention_floor_state_dump_dir}/after-fresh-process.json"
    NEREUS_DELAY_KAFKA_RETENTION_FLOOR_PHASE=prepare \
    NEREUS_DELAY_KAFKA_RETENTION_FLOOR_STATE_DUMP_DIR="${retention_floor_state_dump_dir}" \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaRetentionFloorSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_all}" \
      -PkafkaRetentionFloorTopic="${retention_floor_topic}" \
      --no-daemon --console=plain
    retention_floor_route_uuid="$(jq -r '.route_uuid' "${retention_floor_state_dump_dir}/before-process-crash.json")"
    NEREUS_DELAY_KAFKA_RETENTION_FLOOR_PHASE=resume \
    NEREUS_DELAY_KAFKA_RETENTION_FLOOR_STATE_DUMP_DIR="${retention_floor_state_dump_dir}" \
    NEREUS_DELAY_KAFKA_RETENTION_FLOOR_ROUTE_UUID="${retention_floor_route_uuid}" \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaRetentionFloorSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_all}" \
      -PkafkaRetentionFloorTopic="${retention_floor_topic}" \
      --no-daemon --console=plain
    echo "Kafka source retention-floor fresh-process recovery E2E passed: separate prepare/resume JVMs preserved stale-offset rejection and current-floor Fetch evidence."
  else
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaRetentionFloorSmoke \
      -PkafkaClientJar="${client_jar}" \
      -PkafkaBootstrap="${bootstrap_all}" \
      -PkafkaRetentionFloorTopic="${retention_floor_topic}" \
      --no-daemon --console=plain
    echo "Kafka source retention-floor E2E passed: real Broker retention advanced the earliest offset, stale source offset was rejected, and the current floor remained readable through guarded Fetch v13 with LSO."
  fi
  exit 0
fi

if [[ "${process_crash_only}" == "1" ]]; then
  process_crash_topic="${KAFKA_DELAY_PROCESS_CRASH_TOPIC:-${source_topic}-process-crash}"
  set +e
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaProcessCrashRecoverySmoke \
    -PkafkaClientJar="${client_jar}" \
    -PkafkaBootstrap="${bootstrap_all}" \
    -PkafkaProcessCrashTopic="${process_crash_topic}" \
    -PkafkaProcessCrashMode=crash \
    --no-daemon --console=plain >"${process_crash_log}" 2>&1
  crash_status=$?
  set -e
  if [[ "${crash_status}" == "0" ]]; then
    cat "${process_crash_log}" >&2
    echo "Kafka process-crash cut unexpectedly returned success" >&2
    exit 1
  fi
  rg -F --quiet "exit value 86" "${process_crash_log}" \
    || { cat "${process_crash_log}" >&2; echo "Kafka process-crash cut did not halt with exit 86" >&2; exit 1; }
  rg -F --quiet "Kafka source process-crash cut reached" "${process_crash_log}" \
    || { cat "${process_crash_log}" >&2; exit 1; }
  rg -F "Kafka source process-crash cut reached" "${process_crash_log}"
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaProcessCrashRecoverySmoke \
    -PkafkaClientJar="${client_jar}" \
    -PkafkaBootstrap="${bootstrap_all}" \
    -PkafkaProcessCrashTopic="${process_crash_topic}" \
    -PkafkaProcessCrashMode=resume \
    --no-daemon --console=plain
  echo "Kafka source process-crash recovery E2E passed: the crashed JVM fetched exact guarded records without ACK, and a fresh same-group process replayed offsets 0 and 1 before committing offset 2."
  exit 0
fi

if [[ "${broker_process_crash_only}" == "1" ]]; then
  start_oxia
  broker_crash_topic="${KAFKA_DELAY_BROKER_PROCESS_CRASH_TOPIC:-${worker_topic}-broker-process-crash}"
  if [[ -n "${broker_process_crash_state_dump_dir}" ]]; then
    mkdir -p "${broker_process_crash_state_dump_dir}"
    rm -f "${broker_process_crash_state_dump_dir}/before-process-crash.json" \
      "${broker_process_crash_state_dump_dir}/after-fresh-process.json"
  fi
  run_worker_smoke "${bootstrap_all}" "${broker_crash_topic}" prepare
  run_broker_process_crash_state_smoke "${bootstrap_all}" "${broker_crash_topic}" before
  "${compose[@]}" kill --signal KILL kafka-1
  wait_for_broker kafka-2
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaSurvivorLeaderRecoverySmoke \
    -PkafkaClientJar="${client_jar}" \
    -PkafkaBootstrap="${bootstrap_survivors}" \
    -PkafkaSurvivorTopics="${broker_crash_topic},${worker_destination_topic},${worker_destination_topic}-receipt" \
    --no-daemon --console=plain
  run_worker_smoke "${bootstrap_survivors}" "${broker_crash_topic}" resume
  "${compose[@]}" start kafka-1
  wait_for_broker kafka-1
  run_broker_process_crash_state_smoke "${bootstrap_all}" "${broker_crash_topic}" after
  echo "Kafka Broker process-crash recovery E2E passed: kafka-1 was SIGKILLed after guarded Worker preparation, the same topic resumed through kafka-2/kafka-3 with real Oxia authority, and kafka-1 rejoined afterward."
  exit 0
fi

if [[ "${leader_placement_only}" == "1" ]]; then
  start_oxia
  leader_placement_topic="${KAFKA_DELAY_LEADER_PLACEMENT_TOPIC:-${worker_topic}-leader-failover}"
  leader_placement_group="${KAFKA_DELAY_LEADER_PLACEMENT_GROUP:-${leader_placement_topic}-group}"
  if [[ -n "${leader_placement_state_dump_dir}" ]]; then
    mkdir -p "${leader_placement_state_dump_dir}"
    rm -f "${leader_placement_state_dump_dir}/before-process-crash.json" \
      "${leader_placement_state_dump_dir}/after-fresh-process.json"
  fi
  run_worker_smoke "${bootstrap_all}" "${leader_placement_topic}" prepare
  NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_TARGET=1 \
    GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaLeaderPlacementSmoke \
      "-PkafkaClientJar=${client_jar}" \
      "-PkafkaBootstrap=${bootstrap_all}" \
      "-PkafkaLeaderPlacementTopic=${leader_placement_topic}" \
      "-PkafkaLeaderPlacementGroup=${leader_placement_group}" \
      --no-daemon --console=plain
  run_broker_recovery_state_smoke "${bootstrap_all}" "${leader_placement_topic}" before \
    "kafka-broker-leader-failover" "${leader_placement_state_dump_dir}"
  NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_TARGET=2 \
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaLeaderPlacementSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaLeaderPlacementTopic=${leader_placement_topic}" \
    "-PkafkaLeaderPlacementGroup=${leader_placement_group}" \
    --no-daemon --console=plain
  run_worker_smoke "${bootstrap_all}" "${leader_placement_topic}" resume ""
  run_broker_recovery_state_smoke "${bootstrap_all}" "${leader_placement_topic}" after \
    "kafka-broker-leader-failover" "${leader_placement_state_dump_dir}"
  echo "Kafka source leader failover E2E passed: Broker-1 remained alive while the replicated source and consumer-coordinator partitions moved to Broker-2, then a fresh Worker resumed the exact guarded source through real Oxia authority."
  exit 0
fi

if [[ "${worker_process_crash_only}" == "1" ]]; then
  start_oxia
  worker_process_crash_topic="${KAFKA_DELAY_WORKER_PROCESS_CRASH_TOPIC:-${worker_topic}-worker-process-crash}"
  export NEREUS_DELAY_KAFKA_WORKER_ROOT="${worker_process_crash_dir}/state"
  export NEREUS_DELAY_KAFKA_PRESERVE_WORKER_CRASH_ROOT=1
  export NEREUS_DELAY_KAFKA_WORKER_CRASH_GATE="${worker_process_crash_gate}"
  export NEREUS_DELAY_KAFKA_WORKER_CRASH_PID_FILE="${worker_process_crash_pid_file}"
  rm -f "${worker_process_crash_gate}" "${worker_process_crash_pid_file}"
  set +e
  run_worker_smoke "${bootstrap_all}" "${worker_process_crash_topic}" crash-wait "" \
    >"${worker_process_crash_log}" 2>&1 &
  worker_process_crash_launcher_pid=$!
  set -e
  crash_gate_deadline=$((SECONDS + 180))
  while (( SECONDS < crash_gate_deadline )); do
    if [[ -f "${worker_process_crash_gate}" && -s "${worker_process_crash_pid_file}" ]]; then
      break
    fi
    if ! kill -0 "${worker_process_crash_launcher_pid}" >/dev/null 2>&1; then
      wait "${worker_process_crash_launcher_pid}" || true
      cat "${worker_process_crash_log}" >&2
      echo "Kafka Worker process-crash JVM exited before its cut gate" >&2
      exit 1
    fi
    sleep 1
  done
  if [[ ! -f "${worker_process_crash_gate}" || ! -s "${worker_process_crash_pid_file}" ]]; then
    cat "${worker_process_crash_log}" >&2
    echo "Kafka Worker process-crash JVM did not reach its cut gate" >&2
    exit 1
  fi
  worker_process_pid="$(<"${worker_process_crash_pid_file}")"
  if ! kill -0 "${worker_process_pid}" >/dev/null 2>&1; then
    cat "${worker_process_crash_log}" >&2
    echo "Kafka Worker process-crash JVM PID is not alive at the cut gate" >&2
    exit 1
  fi
  cat "${worker_process_crash_log}"
  kill -KILL "${worker_process_pid}"
  rm -f "${worker_process_crash_gate}"
  set +e
  wait "${worker_process_crash_launcher_pid}"
  worker_process_crash_status=$?
  set -e
  worker_process_crash_launcher_pid=""
  if [[ "${worker_process_crash_status}" == "0" ]]; then
    echo "Kafka Worker process-crash JVM unexpectedly returned success after SIGKILL" >&2
    exit 1
  fi
  for attempt in $(seq 1 90); do
    set +e
    run_worker_smoke "${bootstrap_all}" "${worker_process_crash_topic}" resume "" \
      >"${worker_process_crash_resume_log}" 2>&1
    resume_status=$?
    set -e
    if [[ "${resume_status}" == "0" ]]; then
      cat "${worker_process_crash_resume_log}"
      break
    fi
    if [[ "${attempt}" == "90" ]]; then
      cat "${worker_process_crash_resume_log}" >&2
      echo "Kafka Worker process-crash recovery did not reacquire the real Oxia lease" >&2
      exit 1
    fi
    sleep 1
  done
  rg -F --quiet "Kafka Worker vertical smoke passed" "${worker_process_crash_resume_log}" \
    || { cat "${worker_process_crash_resume_log}" >&2; exit 1; }
  echo "Kafka Worker process-crash recovery E2E passed: a real Worker JVM was SIGKILLed after opening the guarded source/runtime with the next record unACKed, and a fresh JVM reopened the exact local Store, reacquired the real Oxia lease, replayed and ACKed the source record, and published the final checkpoint."
  exit 0
fi

if [[ "${worker_ack_process_crash_only}" == "1" ]]; then
  start_oxia
  worker_ack_process_crash_topic="${KAFKA_DELAY_WORKER_ACK_PROCESS_CRASH_TOPIC:-${worker_topic}-worker-ack-process-crash}"
  export NEREUS_DELAY_KAFKA_WORKER_ROOT="${worker_ack_process_crash_dir}/state"
  export NEREUS_DELAY_KAFKA_PRESERVE_WORKER_CRASH_ROOT=1
  export NEREUS_DELAY_KAFKA_WORKER_ACK_PROCESS_CRASH_STATE_DUMP_DIR="${worker_ack_process_crash_state_dump_dir}"
  export NEREUS_DELAY_KAFKA_WORKER_ACK_CRASH_GATE="${worker_ack_process_crash_gate}"
  export NEREUS_DELAY_KAFKA_WORKER_ACK_CRASH_PID_FILE="${worker_ack_process_crash_pid_file}"
  rm -f "${worker_ack_process_crash_gate}" "${worker_ack_process_crash_pid_file}"
  set +e
  run_worker_smoke "${bootstrap_all}" "${worker_ack_process_crash_topic}" ack-crash-wait "" \
    >"${worker_ack_process_crash_log}" 2>&1 &
  worker_ack_process_crash_launcher_pid=$!
  set -e
  ack_crash_gate_deadline=$((SECONDS + 180))
  while (( SECONDS < ack_crash_gate_deadline )); do
    if [[ -f "${worker_ack_process_crash_gate}" && -s "${worker_ack_process_crash_pid_file}" ]]; then
      break
    fi
    if ! kill -0 "${worker_ack_process_crash_launcher_pid}" >/dev/null 2>&1; then
      wait "${worker_ack_process_crash_launcher_pid}" || true
      cat "${worker_ack_process_crash_log}" >&2
      echo "Kafka Worker ACK process-crash JVM exited before its cut gate" >&2
      exit 1
    fi
    sleep 1
  done
  if [[ ! -f "${worker_ack_process_crash_gate}" || ! -s "${worker_ack_process_crash_pid_file}" ]]; then
    cat "${worker_ack_process_crash_log}" >&2
    echo "Kafka Worker ACK process-crash JVM did not reach its cut gate" >&2
    exit 1
  fi
  worker_ack_process_pid="$(<"${worker_ack_process_crash_pid_file}")"
  if ! kill -0 "${worker_ack_process_pid}" >/dev/null 2>&1; then
    cat "${worker_ack_process_crash_log}" >&2
    echo "Kafka Worker ACK process-crash JVM PID is not alive at the cut gate" >&2
    exit 1
  fi
  rg -F "Kafka Worker ACK process-crash cut reached" "${worker_ack_process_crash_log}"
  kill -KILL "${worker_ack_process_pid}"
  rm -f "${worker_ack_process_crash_gate}"
  set +e
  wait "${worker_ack_process_crash_launcher_pid}"
  worker_ack_process_crash_status=$?
  set -e
  worker_ack_process_crash_launcher_pid=""
  if [[ "${worker_ack_process_crash_status}" == "0" ]]; then
    echo "Kafka Worker ACK process-crash JVM unexpectedly returned success after SIGKILL" >&2
    exit 1
  fi
  for attempt in $(seq 1 90); do
    set +e
    run_worker_smoke "${bootstrap_all}" "${worker_ack_process_crash_topic}" resume "" \
      >"${worker_ack_process_crash_resume_log}" 2>&1
    resume_status=$?
    set -e
    if [[ "${resume_status}" == "0" ]]; then
      cat "${worker_ack_process_crash_resume_log}"
      break
    fi
    if [[ "${attempt}" == "90" ]]; then
      cat "${worker_ack_process_crash_resume_log}" >&2
      echo "Kafka Worker ACK process-crash recovery did not reacquire the real Oxia lease" >&2
      exit 1
    fi
    sleep 1
  done
  rg -F --quiet "Kafka Worker vertical smoke passed" "${worker_ack_process_crash_resume_log}" \
    || { cat "${worker_ack_process_crash_resume_log}" >&2; exit 1; }
  echo "Kafka Worker ACK process-crash recovery E2E passed: the Worker Store WriteBatch was durable before SIGKILL and before Kafka commitSync ACK, and a fresh JVM replayed the exact source record through real Oxia authority, dedupe, ACK and final checkpoint."
  exit 0
fi

if [[ "${broker_network_partition_only}" == "1" ]]; then
  start_oxia
  broker_network_partition_topic="${KAFKA_DELAY_BROKER_NETWORK_PARTITION_TOPIC:-${worker_topic}-broker-network-partition}"
  if [[ -n "${broker_network_state_dump_dir}" ]]; then
    mkdir -p "${broker_network_state_dump_dir}"
    rm -f "${broker_network_state_dump_dir}/before-process-crash.json" \
      "${broker_network_state_dump_dir}/after-fresh-process.json"
  fi
  run_worker_smoke "${bootstrap_all}" "${broker_network_partition_topic}" prepare
  run_broker_recovery_state_smoke "${bootstrap_all}" "${broker_network_partition_topic}" before \
    "kafka-broker-network-partition" "${broker_network_state_dump_dir}"
  network_name="${compose_project}_default"
  kafka_1_container="$("${compose[@]}" ps -q kafka-1)"
  test -n "${kafka_1_container}"
  docker network disconnect "${network_name}" "${kafka_1_container}"
  if docker network inspect --format '{{json .Containers}}' "${network_name}" | rg -F --quiet "${kafka_1_container}"; then
    echo "Kafka Broker network partition did not disconnect kafka-1" >&2
    exit 1
  fi
  wait_for_broker kafka-2
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaSurvivorLeaderRecoverySmoke \
    -PkafkaClientJar="${client_jar}" \
    -PkafkaBootstrap="${bootstrap_survivors}" \
    -PkafkaSurvivorTopics="${broker_network_partition_topic},${worker_destination_topic},${worker_destination_topic}-receipt" \
    --no-daemon --console=plain
  run_worker_smoke "${bootstrap_survivors}" "${broker_network_partition_topic}" resume ""
  docker network connect "${network_name}" "${kafka_1_container}"
  if ! docker network inspect --format '{{json .Containers}}' "${network_name}" | rg -F --quiet "${kafka_1_container}"; then
    echo "Kafka Broker network partition did not reconnect kafka-1" >&2
    exit 1
  fi
  wait_for_broker kafka-1
  run_broker_recovery_state_smoke "${bootstrap_all}" "${broker_network_partition_topic}" after \
    "kafka-broker-network-partition" "${broker_network_state_dump_dir}"
  echo "Kafka Broker network-partition recovery E2E passed: kafka-1 stayed alive but was disconnected from the Compose network after guarded Worker preparation, the same topic resumed through kafka-2/kafka-3 with real Oxia Worker authority and source apply/ACK/checkpoint, and kafka-1 reconnected afterward."
  exit 0
fi

if [[ "${half_open_only}" == "1" ]]; then
  start_oxia
  half_open_topic="${KAFKA_DELAY_HALF_OPEN_TOPIC:-${worker_topic}-half-open}"
  half_open_group="${KAFKA_DELAY_HALF_OPEN_GROUP:-${half_open_topic}-group}"
  half_open_bootstrap="127.0.0.1:${broker_1_port}"
  if [[ -n "${half_open_state_dump_dir}" ]]; then
    mkdir -p "${half_open_state_dump_dir}"
    rm -f "${half_open_state_dump_dir}/before-process-crash.json" \
      "${half_open_state_dump_dir}/after-fresh-process.json"
  fi
  NEREUS_DELAY_KAFKA_WORKER_GROUP_ID="${half_open_group}" \
    run_worker_smoke "${half_open_bootstrap}" "${half_open_topic}" prepare ""
  NEREUS_DELAY_KAFKA_LEADER_PLACEMENT_TARGET=1 \
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaLeaderPlacementSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaLeaderPlacementTopic=${half_open_topic}" \
    "-PkafkaLeaderPlacementGroup=${half_open_group}" \
    --no-daemon --console=plain
  run_broker_recovery_state_smoke "${bootstrap_all}" "${half_open_topic}" before \
    "kafka-half-open" "${half_open_state_dump_dir}"

  touch "${half_open_hold_file}"
  set +e
  NEREUS_DELAY_KAFKA_WORKER_GROUP_ID="${half_open_group}" \
  NEREUS_DELAY_KAFKA_WORKER_PROCESS_CRASH_STATE_DUMP_DIR="${half_open_worker_state_dir}" \
    run_worker_smoke "${half_open_bootstrap}" "${half_open_topic}" resume "" \
      >"${half_open_worker_log}" 2>&1 &
  half_open_worker_pid=$!
  set -e
  hold_deadline=$((SECONDS + 60))
  while [[ ! -s "${half_open_ack_file}" ]]; do
    if (( SECONDS >= hold_deadline )); then
      cat "${half_open_worker_log}" >&2 || true
      cat "${half_open_log}" >&2 || true
      echo "Kafka half-open proxy did not hold a real Broker response" >&2
      exit 1
    fi
    if ! kill -0 "${half_open_worker_pid}" >/dev/null 2>&1; then
      cat "${half_open_worker_log}" >&2 || true
      cat "${half_open_log}" >&2 || true
      echo "Kafka Worker exited before the half-open hold was observed" >&2
      exit 1
    fi
    sleep 1
  done
  if ! kill -0 "${half_open_worker_pid}" >/dev/null 2>&1; then
    cat "${half_open_worker_log}" >&2 || true
    echo "Kafka Worker did not remain live across the half-open deadline" >&2
    exit 1
  fi
  half_open_wait_seconds=$(( (half_open_channel_deadline_ms + 999) / 1000 + 4 ))
  sleep "${half_open_wait_seconds}"
  if ! kill -0 "${half_open_worker_pid}" >/dev/null 2>&1; then
    cat "${half_open_worker_log}" >&2 || true
    echo "Kafka Worker exited before the half-open channel was released" >&2
    exit 1
  fi
  touch "${half_open_release_file}"
  release_deadline=$((SECONDS + 30))
  while [[ ! -s "${half_open_release_observed_file}" ]]; do
    if (( SECONDS >= release_deadline )); then
      cat "${half_open_log}" >&2 || true
      echo "Kafka half-open proxy did not observe release" >&2
      exit 1
    fi
    sleep 1
  done
  worker_deadline=$((SECONDS + 180))
  worker_exit=1
  while kill -0 "${half_open_worker_pid}" >/dev/null 2>&1; do
    if (( SECONDS >= worker_deadline )); then
      cat "${half_open_worker_log}" >&2 || true
      echo "Kafka Worker did not recover after half-open release" >&2
      exit 1
    fi
    sleep 1
  done
  set +e
  wait "${half_open_worker_pid}"
  worker_exit=$?
  set -e
  half_open_worker_pid=""
  if [[ "${worker_exit}" != "0" ]]; then
    cat "${half_open_worker_log}" >&2 || true
    echo "Kafka Worker fresh-process recovery failed after half-open release" >&2
    exit 1
  fi
  [[ -s "${half_open_post_release_file}" ]] || {
    cat "${half_open_log}" >&2 || true
    echo "Kafka half-open proxy did not forward after release" >&2
    exit 1
  }
  rg -F --quiet "Kafka Worker vertical smoke passed" "${half_open_worker_log}" \
    || { cat "${half_open_worker_log}" >&2; exit 1; }
  rg -F --quiet "Kafka Worker authority smoke passed" "${half_open_worker_log}" \
    || { cat "${half_open_worker_log}" >&2; exit 1; }
  hold_duration_ms="$(awk -F= '$1 == "hold_duration_ms" {print $2}' \
    "${half_open_release_observed_file}" | tail -n 1)"
  if ! [[ "${hold_duration_ms}" =~ ^[0-9]+$ ]] \
      || (( hold_duration_ms < half_open_channel_deadline_ms )); then
    cat "${half_open_release_observed_file}" >&2 || true
    echo "Kafka half-open hold did not cross the configured channel deadline" >&2
    exit 1
  fi
  half_open_worker_after="${half_open_worker_state_dir}/after-fresh-process.json"
  [[ -s "${half_open_worker_after}" ]] \
    && jq -e \
       '.schema == "nereus-delay-chaos-durable-state-dump"
       and .cell == "kafka-worker-process-crash"
       and .phase == "RECOVERED_AFTER_FRESH_PROCESS"
       and (.process_pid | type == "number")
       and .applied_offset == 1
       and .store_write_batch_durable == true
       and .source_ack_committed == true
       and .durable_store_read == true
       and .dump_forced == true' "${half_open_worker_after}" >/dev/null \
    || { cat "${half_open_worker_log}" >&2; echo "fresh Worker state dump is missing or invalid" >&2; exit 1; }
  if [[ -n "${half_open_state_dump_dir}" ]]; then
    mkdir -p "${half_open_state_dump_dir}"
    jq -n --argjson deadline_ms "${half_open_channel_deadline_ms}" \
      --argjson duration_ms "${hold_duration_ms}" \
      --arg worker_log "${half_open_state_dump_dir}/worker.log" \
      --arg worker_after "${half_open_state_dump_dir}/worker-state/after-fresh-process.json" \
      '{schema:"nereus-delay-half-open-transport-e2e",status:"PASS",cell:"kafka-half-open",
        channel_deadline_ms:$deadline_ms,hold_duration_ms:$duration_ms,
        hold_crossed_channel_deadline:($duration_ms >= $deadline_ms),
        worker_log:$worker_log,worker_after_dump:$worker_after,
        real_socket_hold:true,release_observed:true,post_release_forward:true,
        fresh_worker_recovery:true}' >"${half_open_state_dump_dir}/half-open-e2e.json"
  fi
  run_broker_recovery_state_smoke "${bootstrap_all}" "${half_open_topic}" after \
    "kafka-half-open" "${half_open_state_dump_dir}"
  echo "Kafka Worker half-open recovery E2E passed: a real Broker response was held on an open TCP channel past the ${half_open_channel_deadline_ms}ms deadline, the fresh Worker remained durable and recovered after release, and real Oxia authority plus source apply/ACK completed."
  exit 0
fi

if [[ "${broker_tcp_cut_only}" == "1" ]]; then
  start_oxia
  broker_tcp_cut_topic="${KAFKA_DELAY_BROKER_TCP_CUT_TOPIC:-${worker_topic}-broker-tcp-cut}"
  broker_tcp_cut_group="${broker_tcp_cut_topic}-group"
  if [[ -n "${broker_tcp_state_dump_dir}" ]]; then
    mkdir -p "${broker_tcp_state_dump_dir}"
    rm -f "${broker_tcp_state_dump_dir}/before-process-crash.json" \
      "${broker_tcp_state_dump_dir}/after-fresh-process.json"
  fi
  probe_broker_tcp_pre_cut_forward
  run_worker_smoke "${bootstrap_all}" "${broker_tcp_cut_topic}" prepare
  if [[ ! -s "${broker_tcp_pre_cut_file}" ]]; then
    cat "${broker_tcp_cut_log}" >&2
    echo "Kafka raw TCP fault proxy did not forward the pre-cut Worker connection" >&2
    exit 1
  fi
  GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaLeaderPlacementSmoke \
    "-PkafkaClientJar=${client_jar}" \
    "-PkafkaBootstrap=${bootstrap_all}" \
    "-PkafkaLeaderPlacementTopic=${broker_tcp_cut_topic}" \
    "-PkafkaLeaderPlacementGroup=${broker_tcp_cut_group}" \
    --no-daemon --console=plain
  run_broker_recovery_state_smoke "${bootstrap_all}" "${broker_tcp_cut_topic}" before \
    "kafka-broker-tcp-cut" "${broker_tcp_state_dump_dir}"
  touch "${broker_tcp_cut_file}"
  cut_deadline=$((SECONDS + 60))
  while [[ ! -f "${broker_tcp_ack_file}" ]]; do
    if (( SECONDS >= cut_deadline )); then
      cat "${broker_tcp_cut_log}" >&2
      echo "Kafka raw TCP fault proxy did not acknowledge the endpoint cut" >&2
      exit 1
    fi
    sleep 1
  done
  probe_broker_tcp_cut_rejection
  NEREUS_DELAY_KAFKA_WORKER_GROUP_ID="${broker_tcp_cut_group}" \
    run_worker_smoke "${bootstrap_all}" "${broker_tcp_cut_topic}" resume ""
  touch "${broker_tcp_release_file}"
  if [[ ! -s "${broker_tcp_post_cut_file}" ]]; then
    cat "${broker_tcp_cut_log}" >&2
    echo "Kafka raw TCP fault proxy did not reject a post-cut Broker-1 connection" >&2
    exit 1
  fi
  if [[ ! -s "${broker_tcp_post_cut_handoff_file}" ]]; then
    cat "${broker_tcp_cut_log}" >&2
    echo "Kafka raw TCP fault proxy did not forward a later post-cut connection to Broker-2" >&2
    exit 1
  fi
  run_broker_recovery_state_smoke "${bootstrap_all}" "${broker_tcp_cut_topic}" after \
    "kafka-broker-tcp-cut" "${broker_tcp_state_dump_dir}"
  echo "Kafka Worker raw TCP Broker-endpoint cut recovery E2E passed: Broker-1 remained alive, the source and selected group-coordinator partitions were explicitly placed on Broker-2, the raw proxy rejected Broker-1 once and handed later connections to Broker-2, and a fresh Worker resumed the same source through the full bootstrap list with real Oxia authority and source apply/ACK/checkpoint."
  exit 0
fi

GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaSmoke \
  -PkafkaClientJar="${client_jar}" \
  -PkafkaBootstrap="${bootstrap_all}" \
  -PkafkaTopic="${topic_1}" \
  --no-daemon --console=plain

GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaSourceSmoke \
  -PkafkaClientJar="${client_jar}" \
  -PkafkaBootstrap="${bootstrap_all}" \
  -PkafkaSourceTopic="${source_topic}" \
  --no-daemon --console=plain

GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaMutationSmoke \
  -PkafkaClientJar="${client_jar}" \
  -PkafkaBootstrap="${bootstrap_all}" \
  -PkafkaMutationTopic="${mutation_topic}" \
  --no-daemon --console=plain

if [[ "${with_oxia}" == "1" ]]; then
  start_oxia
fi
run_mutation_worker_smoke "${bootstrap_all}"
run_route_worker_smoke "${bootstrap_all}"
run_worker_smoke "${bootstrap_all}" "${worker_topic}"
restart_worker_topic="${KAFKA_DELAY_RESTART_WORKER_TOPIC:-${worker_topic}-broker-restart}"
run_worker_smoke "${bootstrap_all}" "${restart_worker_topic}" prepare

run_k2_smoke "${bootstrap_all}"

"${compose[@]}" stop kafka-1
wait_for_broker kafka-2
GRADLE_USER_HOME="${gradle_user_home}" ./gradlew runRealKafkaSmoke \
  -PkafkaClientJar="${client_jar}" \
  -PkafkaBootstrap="${bootstrap_survivors}" \
  -PkafkaTopic="${topic_1}" \
  -PsmokeMode=preserve \
  --no-daemon --console=plain

run_worker_smoke "${bootstrap_survivors}" "${restart_worker_topic}" resume

if [[ "${route_failover}" == "1" && "${with_oxia}" == "1" ]]; then
  echo "Kafka source/Worker/K1/K2 real-client E2E passed: guarded source ACK/restart, accepted Route Worker apply across broker-1 failover, assignment recovery to RocksDB Worker apply before and after broker-1 failover, source-applied physical publish with typed KAFKA_TRANSACTIONAL_RECEIPT Outcome and payload readback, same-topic Worker resume after failover, K1 identity/failover, and K2 atomic target+receipt commit, abort, and delete/recreate fence."
else
  echo "Kafka source/Worker/K1/K2 real-client E2E passed: guarded source ACK/restart, assignment recovery to RocksDB Worker apply before and after broker-1 failover, source-applied physical publish with typed KAFKA_TRANSACTIONAL_RECEIPT Outcome and payload readback, same-topic Worker resume after failover, K1 identity/failover, and K2 atomic target+receipt commit, abort, and delete/recreate fence."
fi
