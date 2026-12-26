#!/bin/sh
# Starts SeaweedFS with its S3 API. Keys come from environment settings, so they
# are never stored in the repository.
#
# Two identities:
#   pipeline: full access, used by extract, load and publish.
#   analyst:  read-only, limited to the gold folder.
set -eu

cat > /tmp/s3.json <<EOF
{
  "identities": [
    {
      "name": "pipeline",
      "credentials": [{"accessKey": "${S3_ACCESS_KEY}", "secretKey": "${S3_SECRET_KEY}"}],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    },
    {
      "name": "analyst",
      "credentials": [{"accessKey": "${S3_ANALYST_ACCESS_KEY}", "secretKey": "${S3_ANALYST_SECRET_KEY}"}],
      "actions": ["Read:${S3_BUCKET}/gold/*", "List:${S3_BUCKET}/gold/*"]
    }
  ]
}
EOF

exec weed server \
  -dir=/data \
  -s3 \
  -s3.port=8333 \
  -s3.config=/tmp/s3.json \
  -volume.max=50 \
  -master.volumeSizeLimitMB=512
