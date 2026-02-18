#!/bin/bash
set -xe

BASE_URL="https://raw.githubusercontent.com/google/perfetto/refs/heads/main/protos/perfetto/trace"

mkdir -p protos
curl "$BASE_URL/perfetto_trace.proto" > protos/perfetto_trace.proto
protoc --descriptor_set_out=protos/perfetto_trace.binpb protos/perfetto_trace.proto
