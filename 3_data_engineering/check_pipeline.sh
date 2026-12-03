#!/usr/bin/env bash

# ============================================================
# EC7 PART 3 - DATA ENGINEERING DIAGNOSTIC CHECK
# Read-only: does not restart, modify, or delete anything.
# ============================================================

set -o pipefail

PASS=0
FAIL=0
SKIP=0

pass() {
    echo "  [PASS] $1"
    PASS=$((PASS + 1))
}

fail() {
    echo "  [FAIL] $1"
    FAIL=$((FAIL + 1))
}

skip() {
    echo "  [SKIP] $1"
    SKIP=$((SKIP + 1))
}

section() {
    echo ""
    echo "============================================================"
    echo "$1"
    echo "============================================================"
}

echo "EC7 PART 3 - DATA ENGINEERING DIAGNOSTICS"
echo "Date: $(date)"
echo "Directory: $(pwd)"

# ------------------------------------------------------------
# 1. Environment configuration
# ------------------------------------------------------------

section "1. ENVIRONMENT CONFIGURATION"

if [ ! -f .env ]; then
    fail ".env file is missing"
else
    set -a
    source <(sed 's/\r$//' .env)
    set +a

    for variable in POSTGRES_USER POSTGRES_PASSWORD POSTGRES_DB CLICKHOUSE_PASSWORD; do
        if [ -n "${!variable:-}" ]; then
            pass "$variable is configured"
        else
            fail "$variable is missing or empty"
        fi
    done
fi

# ------------------------------------------------------------
# 2. Connector template
# ------------------------------------------------------------

section "2. DEBEZIUM CONNECTOR CONFIGURATION"

CONFIG_FILE="kafka-connect/connector-config.json"

if [ -f "$CONFIG_FILE" ]; then
    if python -m json.tool "$CONFIG_FILE" > /dev/null 2>&1; then
        pass "Connector template is valid JSON"
    else
        fail "Connector template contains invalid JSON"
    fi

    if [ -n "${POSTGRES_USER:-}" ] &&
       [ -n "${POSTGRES_PASSWORD:-}" ] &&
       [ -n "${POSTGRES_DB:-}" ]; then

        render_template() {
            local content
            content=$(cat "$1")
            content="${content//\$\{POSTGRES_USER\}/$POSTGRES_USER}"
            content="${content//\$\{POSTGRES_PASSWORD\}/$POSTGRES_PASSWORD}"
            content="${content//\$\{POSTGRES_DB\}/$POSTGRES_DB}"
            printf '%s' "$content"
        }

        if render_template "$CONFIG_FILE" | python -c '
import json, sys
d = json.load(sys.stdin)
c = d["config"]
keys = ["database.user", "database.password", "database.dbname"]
assert all(c.get(k) and not c[k].startswith("${") for k in keys)
assert d.get("name") == "orders-postgres-connector"
' 2>/dev/null; then
            pass "Connector placeholders render successfully"
        else
            fail "Connector template rendering failed"
        fi
    else
        skip "Rendering test - required .env variables unavailable"
    fi
else
    fail "Connector configuration file is missing"
fi

# ------------------------------------------------------------
# 3. Docker Compose configuration
# ------------------------------------------------------------

section "3. DOCKER COMPOSE"

if docker compose -f docker-compose.yaml config -q 2>/dev/null; then
    pass "Docker Compose configuration is valid"
else
    fail "Docker Compose configuration is invalid"
fi

if docker info > /dev/null 2>&1; then
    pass "Docker Engine is responding"
else
    fail "Docker Engine is unavailable"
fi

echo ""
echo "Container overview:"
docker compose -f docker-compose.yaml ps -a 2>/dev/null ||
    echo "Unable to retrieve Compose container status"

# ------------------------------------------------------------
# 4. PostgreSQL
# ------------------------------------------------------------

section "4. POSTGRESQL DATABASE"

if docker compose -f docker-compose.yaml ps --status running -q postgres | grep -q .; then

    if docker compose -f docker-compose.yaml exec -T postgres \
        sh -c 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
        > /dev/null 2>&1; then
        pass "PostgreSQL is accepting connections"
    else
        fail "PostgreSQL is not accepting connections"
    fi

    DB_RESULT=$(docker compose -f docker-compose.yaml exec -T postgres \
        sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "SELECT current_database() || chr(124) || current_user;"' \
        2>/dev/null | tr -d '\r')

    if [ -n "$DB_RESULT" ]; then
        pass "Database connection and identity query succeeded"
        echo "  Database and user: $DB_RESULT"
    else
        fail "Could not query the configured database"
    fi
else
    skip "PostgreSQL checks - container is not running"
fi

# ------------------------------------------------------------
# 5. Kafka Connect and Debezium
# ------------------------------------------------------------

section "5. KAFKA CONNECT AND DEBEZIUM"

CONNECT_URL="http://localhost:8083"

if curl -fsS "$CONNECT_URL/" > /dev/null 2>&1; then
    pass "Kafka Connect REST API is responding"

    if curl -fsS "$CONNECT_URL/connectors" |
        python -c '
import json, sys
connectors = json.load(sys.stdin)
sys.exit(0 if "orders-postgres-connector" in connectors else 1)
' 2>/dev/null; then
        pass "orders-postgres-connector is registered"

        STATUS=$(curl -fsS \
            "$CONNECT_URL/connectors/orders-postgres-connector/status" 2>/dev/null)

        if [ -n "$STATUS" ]; then
            echo "$STATUS" | python -c '
import json, sys
d = json.load(sys.stdin)
print("  Connector state:", d.get("connector", {}).get("state", "UNKNOWN"))
for task in d.get("tasks", []):
    print("  Task", task.get("id"), "state:", task.get("state", "UNKNOWN"))
' 2>/dev/null

            if echo "$STATUS" | python -c '
import json, sys
d=json.load(sys.stdin)
ok = d.get("connector", {}).get("state") == "RUNNING"
ok = ok and bool(d.get("tasks"))
ok = ok and all(t.get("state") == "RUNNING" for t in d["tasks"])
sys.exit(0 if ok else 1)
' 2>/dev/null; then
                pass "Debezium connector and tasks are RUNNING"
            else
                fail "Debezium connector or one of its tasks is not RUNNING"
            fi
        else
            fail "Could not retrieve connector status"
        fi
    else
        fail "Debezium connector is not registered"
    fi
else
    skip "Kafka Connect checks - REST API is unavailable"
fi

# ------------------------------------------------------------
# 6. Kafka CDC topic
# ------------------------------------------------------------

section "6. KAFKA CDC TOPIC"

if docker inspect de-kafka1 --format '{{.State.Running}}' 2>/dev/null |
    grep -q true; then

    if docker exec de-kafka1 kafka-topics \
        --bootstrap-server kafka1:9092 --list 2>/dev/null |
        grep -Fxq 'dbserver1.public.orders'; then
        pass "CDC topic dbserver1.public.orders exists"
    else
        fail "CDC topic dbserver1.public.orders is missing"
    fi
else
    skip "CDC topic check - de-kafka1 is not running"
fi

# ------------------------------------------------------------
# 7. ClickHouse
# ------------------------------------------------------------

section "7. CLICKHOUSE"

if curl -fsS http://localhost:8123/ping 2>/dev/null |
    grep -q 'Ok'; then
    pass "ClickHouse HTTP interface is responding"
else
    skip "ClickHouse HTTP check - unavailable or not running"
fi

# ------------------------------------------------------------
# 8. Final report
# ------------------------------------------------------------

section "FINAL DIAGNOSTIC SUMMARY"

echo "Passed: $PASS"
echo "Failed: $FAIL"
echo "Skipped: $SKIP"

echo ""
if [ "$FAIL" -eq 0 ] && [ "$SKIP" -eq 0 ]; then
    echo "RESULT: ALL CHECKS PASSED"
elif [ "$FAIL" -gt 0 ]; then
    echo "RESULT: ISSUES FOUND - REVIEW FAILED CHECKS"
else
    echo "RESULT: INCOMPLETE - SOME SERVICES WERE UNAVAILABLE"
fi

echo ""
echo "This diagnostic script does not modify containers, databases,"
echo "credentials, connector registrations, or Docker volumes."
