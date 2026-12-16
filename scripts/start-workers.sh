#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

start_kafka() {
    docker compose up -d --wait kafka-1 kafka-2 kafka-3
}

case "${1:-all}" in
    all)
        start_kafka
        docker compose up -d consumer-1 consumer-2 consumer-3 consumer-4
        docker compose up -d producer-1 producer-2 producer-3
        ;;
    kafka)
        start_kafka
        ;;
    consumers)
        docker compose up -d consumer-1 consumer-2 consumer-3 consumer-4
        ;;
    producers)
        docker compose up -d producer-1 producer-2 producer-3
        ;;
    *)
        echo "Usage: $0 [all|kafka|consumers|producers]" >&2
        exit 2
        ;;
esac
