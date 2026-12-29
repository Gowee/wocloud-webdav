#!/bin/sh
for i in $(seq 1 30); do
  curl -fsS -X OPTIONS http://127.0.0.1:18080/ >/dev/null 2>&1 && exit 0
  sleep 1
done
exit 1
