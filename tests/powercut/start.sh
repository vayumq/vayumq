#!/bin/bash
# /data is a LazyFS mount over /lazy/data: writes stay in LazyFS's memory until fsync.
mkdir -p /lazy/data /data
fusermount3 -uz /data 2>/dev/null || true
cat > /lazy/config <<C
[faults]
fifo_path="/lazy/fifo"
[cache]
apply_eviction=false
[cache.simple]
custom_size="2GB"
blocks_per_page=1
[filesystem]
logfile=""
log_all_operations=false
C
# Power cut (powercut.sh): kill -9 LazyFS and the broker together; unfsynced writes die with LazyFS.
# This loop then mounts again over what reached /lazy/data and restarts the broker.
while true; do
  umount -l /data 2>/dev/null || fusermount3 -uz /data 2>/dev/null || true
  /opt/lazyfs/lazyfs/build/lazyfs /data --config-path /lazy/config -o allow_other -o modules=subdir -o subdir=/lazy/data -f &
  lz=$!
  for _ in $(seq 100); do mountpoint -q /data && break; sleep 0.1; done
  mountpoint -q /data || { echo "lazyfs did not mount"; exit 1; }
  /vayu start --listen "0.0.0.0:${PORT:-23092}" --advertised-host localhost --data-dir /data "$@" &
  wait $!
  kill -9 $lz 2>/dev/null; wait $lz 2>/dev/null
done
