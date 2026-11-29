#!/bin/bash
# start live load: producers + consumer groups in containers (names vayu-demo-load-*)
SECS=${SECS:-120}
PY() { docker run -d --rm --name "vayu-demo-load-$1" --network host -v /var/tmp/vayu-demo/work:/work -v vayumq-compat-py-2.16.2:/deps -e PYTHONPATH=/deps python:3.12.16-slim python /work/workload.py "${@:2}"; }
rm -f work/stop-consumers
PY clicks produce localhost:9492 clicks ${CLICKS:-24000} $SECS
PY orders produce localhost:9492 orders ${ORDERS:-3000} $SECS
PY profiles produce localhost:9492 profiles ${PROFILES:-1500} $SECS
PY g1 consume localhost:9492 order-fulfilment orders 0
PY g2 consume localhost:9492 payment-ledger payments 0
PY g3 consume localhost:9492 clickstream-analytics clickstream 0
PY g4 consume localhost:9492 fraud-scoring payments ${FRAUD:-1200}
PY g5 consume localhost:9492 retry-worker payment.retries 0
