#!/bin/bash
# Scene 7: the same console, standalone, against Apache Kafka.
source "$(dirname "$0")/lib.sh"
export VAYU_CONSOLE_CONFIG=/var/tmp/vayu-demo/console-kafka.toml
sleep 0.5
run "docker ps --format '{{.Image}}  {{.Ports}}' --filter name=vayu-demo-kafka"
run vayu console -b apache-kafka=localhost:9493 --listen 127.0.0.1:9480
