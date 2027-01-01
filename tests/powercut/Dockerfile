# LazyFS (the file system Jepsen uses to lose unfsynced writes), same release as jepsen.lazyfs.
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends g++ cmake make libfuse3-dev fuse3 git ca-certificates \
 && git clone --depth 1 --branch 0.3.0 https://github.com/dsrhaslab/lazyfs.git /opt/lazyfs \
 && cd /opt/lazyfs/libs/libpcache && ./build.sh && cd /opt/lazyfs/lazyfs && ./build.sh \
 && sed -i 's/^#\s*user_allow_other/user_allow_other/' /etc/fuse.conf \
 && apt-get purge -y g++ cmake make git && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*
COPY start.sh powercut.sh /
ENTRYPOINT ["/start.sh"]
