#!/bin/sh
set -eu

cd "$(dirname "$0")/.."

stop_kafka() {
    docker compose stop -t 60 kafka-1 kafka-2 kafka-3
}

case "${1:-all}" in
    all)
        docker compose stop producer-1 producer-2 producer-3
        docker compose stop consumer-1 consumer-2 consumer-3 consumer-4
        stop_kafka
        ;;
    kafka)
        stop_kafka
        ;;
    consumers)
        docker compose stop consumer-1 consumer-2 consumer-3 consumer-4
        ;;
    producers)
        docker compose stop producer-1 producer-2 producer-3
        ;;
    *)
        echo "Usage: $0 [all|kafka|consumers|producers]" >&2
        exit 2
        ;;
esac
