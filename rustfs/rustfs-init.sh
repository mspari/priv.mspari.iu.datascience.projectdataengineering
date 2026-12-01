#!/usr/bin/env bash
# goal: create the lake buckets once rustfs is healthy
# executed by: rustfs-init

# stop at the first error
set -euo pipefail

aws s3 mb s3://checkpoint || echo "checkpoint already exists"
aws s3 mb s3://bronze || echo "bronze already exists"
aws s3 mb s3://quarantine || echo "quarantine already exists"
aws s3 mb s3://silver || echo "silver already exists"
aws s3 mb s3://gold || echo "gold already exists"