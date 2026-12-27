#!/usr/bin/env bash
# Start the example stack and wait until every server answers.
# Needs SELF_HOSTED_PASSWORD (see docker-compose.yml).
set -euo pipefail
cd "$(dirname "$0")"
docker compose up -d

ready() {
  # Any HTTP status will do: it means the server itself is answering.
  curl -s -o /dev/null http://127.0.0.1:9324/ &&
    curl -s -o /dev/null http://127.0.0.1:8333/ &&
    docker compose exec -T redis redis-cli ping 2>/dev/null | grep -q PONG &&
    # Expanded inside the container, from its own environment.
    # shellcheck disable=SC2016
    docker compose exec -T mongodb sh -c \
      'mongosh --quiet -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --eval 1' \
      >/dev/null 2>&1
}

for _ in $(seq 60); do
  if ready; then exit 0; fi
  sleep 2
done
docker compose ps -a
docker compose logs --tail 50
echo "The self-hosted stack did not become ready" >&2
exit 1
