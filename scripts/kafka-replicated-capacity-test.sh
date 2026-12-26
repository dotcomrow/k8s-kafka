#!/usr/bin/env bash
set -euo pipefail

kube=(kubectl)
if [[ "${1:-}" == "--teleport" ]]; then
  kube=(tsh kubectl)
  shift
fi
if [[ $# -ne 0 ]]; then
  echo "Usage: $0 [--teleport]" >&2
  exit 2
fi

namespace=kafka
job="kafka-capacity-$(date -u +%Y%m%d%H%M%S)-$$"
bootstrap=kafka-0.kafka-hs.kafka.svc.internal.lan:9094,kafka-1.kafka-hs.kafka.svc.internal.lan:9094,kafka-2.kafka-hs.kafka.svc.internal.lan:9094

statefulset="$("${kube[@]}" get statefulset -n "$namespace" kafka -o json)"
jq -e '.spec.replicas == 3 and .status.readyReplicas == 3' <<<"$statefulset" >/dev/null
image="$("${kube[@]}" get pod -n "$namespace" kafka-0 \
  -o 'jsonpath={.status.containerStatuses[?(@.name=="broker")].imageID}')"
image="${image#docker-pullable://}"
image="${image#docker://}"
if [[ "$image" != *@sha256:* ]]; then
  echo "The running broker image must resolve to a pullable digest." >&2
  exit 1
fi

benchmark="$(cat <<'BENCHMARK'
set -eu
bin=/opt/kafka/bin
topics() {
  "$bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" "$@"
}
topics --create --topic "$TOPIC" --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2 --config retention.ms=600000 --config segment.ms=120000
trap 'topics --delete --topic "$TOPIC"' EXIT
topics --describe --topic "$TOPIC"

"$bin/kafka-consumer-perf-test.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
  --group "$TOPIC" --messages 18000 --timeout 25000 >/tmp/consumer.log 2>&1 &
consumer_pid=$!

producer_exit=0
"$bin/kafka-producer-perf-test.sh" --topic "$TOPIC" --num-records 18000 \
  --record-size 1024 --throughput 150 \
  --producer-props "bootstrap.servers=$BOOTSTRAP" acks=all enable.idempotence=true \
    linger.ms=5 request.timeout.ms=10000 delivery.timeout.ms=20000 \
  >/tmp/producer.log 2>&1 || producer_exit=$?
cat /tmp/producer.log
if [ "$producer_exit" -ne 0 ]; then
  kill "$consumer_pid" 2>/dev/null || true
  wait "$consumer_pid" 2>/dev/null || true
  exit "$producer_exit"
fi
grep -q '^18000 records sent,' /tmp/producer.log

consumer_exit=0
wait "$consumer_pid" || consumer_exit=$?
cat /tmp/consumer.log
test "$consumer_exit" -eq 0
awk -F, '$5+0 == 18000 {done=1} END {exit !done}' /tmp/consumer.log
topics --describe --topic "$TOPIC"
BENCHMARK
)"

jq -n --arg name "$job" --arg namespace "$namespace" --arg image "$image" \
  --arg bootstrap "$bootstrap" --arg benchmark "$benchmark" '{
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: {name: $name, namespace: $namespace},
    spec: {
      backoffLimit: 0,
      activeDeadlineSeconds: 275,
      ttlSecondsAfterFinished: 1200,
      template: {spec: {
        restartPolicy: "Never",
        automountServiceAccountToken: false,
        containers: [{
          name: "benchmark",
          image: $image,
          imagePullPolicy: "IfNotPresent",
          env: [
            {name: "BOOTSTRAP", value: $bootstrap},
            {name: "TOPIC", value: $name},
            {name: "KAFKA_HEAP_OPTS", value: "-Xms32m -Xmx192m"}
          ],
          resources: {
            requests: {cpu: "150m", memory: "256Mi"},
            limits: {cpu: "1", memory: "768Mi"}
          },
          command: ["/bin/sh", "-c"],
          args: [$benchmark]
        }]
      }}
    }
  }' | "${kube[@]}" create -f -

epoch=$SECONDS
status=""
while (( SECONDS - epoch < 310 )); do
  status="$("${kube[@]}" get job -n "$namespace" "$job" -o json | jq -r \
    '.status.conditions[]? | select(.status == "True" and (.type == "Complete" or .type == "Failed")) | .type')"
  if [[ -n "$status" ]]; then
    break
  fi
  sleep 4
done

"${kube[@]}" logs -n "$namespace" "job/$job"
if [[ -z "$status" ]]; then
  echo "Benchmark state is still pending. Check job/$job in namespace $namespace." >&2
  exit 1
fi

# Only the topic unique to this finished job can be removed here.
topics="$("${kube[@]}" exec -n "$namespace" kafka-0 -c broker -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$bootstrap" --list)"
if grep -Fxq "$job" <<<"$topics"; then
  "${kube[@]}" exec -n "$namespace" kafka-0 -c broker -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$bootstrap" --delete --topic "$job"
fi
[[ "$status" == "Complete" ]]
