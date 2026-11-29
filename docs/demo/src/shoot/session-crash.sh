#!/bin/bash
# Scene 5: kill -9 the broker while an acks=all producer (tests/crash.py) writes, restart, verify.
source "$(dirname "$0")/lib.sh"
sleep 0.5
run acked-producer payments.ledger
sleep 1
run acked-progress 4
run 'kill -9 $(cat broker.pid)'
run acked-progress 3
typed 'vayu start --console 127.0.0.1:9480 &>> broker.log &'
# same command, in its own session (setsid) so it keeps running after this recording ends
VAYUMQ_LISTEN=0.0.0.0:9492 setsid vayu start --console 127.0.0.1:9480 &>> broker.log < /dev/null &
echo $! > broker.pid
sleep 3
run "grep -E 'recovered|opened' broker.log | tail -n 3 | cut -c 37-170"
run acked-progress 5
run acked-verify payments.ledger
sleep 3
