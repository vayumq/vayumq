#!/bin/sh
# LazyFS first, so nothing more reaches the backing dir, then the broker.
pkill -9 -x lazyfs; pkill -9 -x vayu
