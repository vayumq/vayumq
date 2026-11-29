#!/bin/bash
# Scene 3: the startup banner (src/banner_art.rs), first run on an empty data dir.
source "$(dirname "$0")/lib.sh"
export VAYUMQ_LISTEN=0.0.0.0:9492
cd fresh || exit 1 # an empty data dir (./data) for a first start
sleep 0.6
run vayu start --console 127.0.0.1:9480
