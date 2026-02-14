#!/usr/bin/env bash
set -e

PROJECT_ID="YOUR_PROJECT_ID"

ITEMS_TOPIC="items-topic"
ITEMS_SUB="items-sub"

DLQ_TOPIC="items-dlq-topic"
DLQ_SUB="items-dlq-sub"

CONTROL_TOPIC="control-topic"
CONTROL_SUB="control-sub"

gcloud config set project $PROJECT_ID

# Topics
gcloud pubsub topics create $ITEMS_TOPIC || true
gcloud pubsub topics create $DLQ_TOPIC || true
gcloud pubsub topics create $CONTROL_TOPIC || true

# Subscriptions
gcloud pubsub subscriptions create $ITEMS_SUB \
  --topic=$ITEMS_TOPIC \
  --ack-deadline=30 \
  --dead-letter-topic=$DLQ_TOPIC \
  --max-delivery-attempts=5 || true

gcloud pubsub subscriptions create $DLQ_SUB \
  --topic=$DLQ_TOPIC \
  --ack-deadline=30 || true

gcloud pubsub subscriptions create $CONTROL_SUB \
  --topic=$CONTROL_TOPIC \
  --ack-deadline=30 || true

echo "✅ Pub/Sub setup complete"
