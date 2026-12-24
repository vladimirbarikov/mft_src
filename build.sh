#!/bin/bash

# MFT (Material Flow Table) Project Build Script
# ========================
#
# DESCRIPTION:
#   Comprehensive build and deployment script for MFT project.
#   Handles sequential image building, registry image pulling, and container
#   creation with dependency awareness, health checks and user confirmation.
#
# USAGE:
#   ./build.sh [OPTIONS]
#
# OPTIONS:
#   --skip-pull           Skip pulling images from Docker registry
#   --skip-build          Skip building local images (mft-airflow, mft-api, mft-db-initializer)
#   --skip-create         Skip container creation step
#   --create-only SERVICE Create only a specific service (e.g., --create-only mft-display-api)
#   --test-display        Test display-api service (health check and endpoint testing)
#   --yes, -y             Automatic yes to all prompts (non-interactive mode)
#   --help                Show this help message
#
# STAGES:
#   1. STAGE 1: Build local images
#      - Builds mft-airflow:3.0.6        (dockerfiles/Dockerfile.airflow)
#      - Builds mft-api:3.12.3-slim      (dockerfiles/Dockerfile.api)
#      - Builds mft-db-initializer:1.0.0 (dockerfiles/Dockerfile.initializer)
#      - Uses 'docker compose build' so tags always match docker-compose.yml
#      - Checks if images exist and asks for rebuild confirmation
#
#   2. STAGE 2: Sequential image pull from registry
#      - postgres, redis, db, postgres-exporter-mft, prometheus, grafana,
#        loki, alloy, clamav, adminer
#      - 5-minute timeout per image, continues on error
#
#   3. STAGE 3: Sequential container creation (matches depends_on order):
#        GROUP 1:  Infrastructure (postgres, redis, db) + wait healthy
#        GROUP 2:  DB Initializer (db_initializer) + wait completed
#        GROUP 3:  Exporters (postgres-exporter-mft) + wait healthy
#        GROUP 4:  Logging (loki, alloy)
#        GROUP 5:  Monitoring (prometheus) + wait healthy
#        GROUP 6:  ClamAV (clamav) + wait healthy
#        GROUP 7:  Airflow Init (airflow-init) + wait completed
#        GROUP 8:  Airflow Core (scheduler, dag-processor, worker, triggerer,
#                  apiserver) + wait healthy (worker, apiserver)
#        GROUP 9:  Additional (adminer, grafana, flower, airflow-cli)
#        GROUP 10: API Services (mft-upload-api, mft-display-api, bp-display-api,
#                  part-history-api, mft-modify-api, bp-upload-api,
#                  bp-interaction-api, bp-modify-api, bp-check-list-upload-api,
#                  bp-check-list-display-api, bp-check-list-modify-api,
#                  production-plan-upload-api, production-plan-modify-api,
#                  production-plan-display-api, bp-monitoring-api)
#
# SERVICE URLS:
#   - Airflow API:                 http://localhost:8080
#   - BP Display API:              http://localhost:5000
#   - Part History API:            http://localhost:5001
#   - MFT Upload API:              http://localhost:5002
#   - MFT Display API:             http://localhost:5003
#   - MFT Modify API:              http://localhost:5004
#   - BP Upload API:               http://localhost:5005
#   - BP Interaction API:          http://localhost:5006
#   - BP Modify API:               http://localhost:5007
#   - BP Checklist Upload API:     http://localhost:5011
#   - BP Checklist Display API:    http://localhost:5012
#   - BP Checklist Modify API:     http://localhost:5013
#   - Production Plan Upload API:  http://localhost:5008
#   - Production Plan Modify API:  http://localhost:5009
#   - Production Plan Display API: http://localhost:5010
#   - BP Monitoring API:           http://localhost:5014
#   - Grafana:                     http://localhost:3000
#   - Prometheus:                  http://localhost:9090
#   - Loki:                        http://localhost:3100
#   - Adminer:                     http://localhost:8081
#   - Flower:                      http://localhost:5555
#
# EXAMPLES:
#   ./build.sh                              # Full build, interactive
#   ./build.sh -y                           # Automatic mode
#   ./build.sh --skip-pull                  # Skip registry pull
#   ./build.sh --create-only mft-modify-api # Create one service
#   ./build.sh --test-display               # Test display-api
#
# VERSION:
#   3.10.0 - Added bp-monitoring-api service to GROUP 10:
#          - Read-only monthly/yearly breakpoint monitoring on port 5014
#            (endpoints/display/bp_monitoring_api.py)
#          - Includes six out-flow sheets, diagnostics and multi-sheet XLSX export
#          - Depends on db_initializer and db; no Airflow or ClamAV dependency
#          - Requires BP_MONITORING_API_PORT in .env (default 5014)
#   3.9.0  - Added checklist display and modify APIs to GROUP 10:
#          - Read-only active/historical checklist display on port 5012
#            (endpoints/display/bp_check_list_display_api.py)
#          - Versioned checklist modification and completion on port 5013
#            (endpoints/modify/bp_check_list_modify_api.py)
#          - Both services depend on db_initializer and db only
#          - Require BP_CHECK_LIST_DISPLAY_API_PORT and
#            BP_CHECK_LIST_MODIFY_API_PORT in .env
#   3.8.0  - Added bp-check-list-upload-api service to GROUP 10:
#          - Breakpoint checklist search and transactional persistence on port 5011
#            (endpoints/upload/bp_check_list_upload_api.py)
#          - Depends on db_initializer and db; no Airflow or ClamAV dependency
#          - Requires BP_CHECK_LIST_UPLOAD_API_PORT in .env (default 5011)
#   3.7.0  - Added production-plan-display-api service to GROUP 10:
#          - Read-only monthly production plan display on port 5010
#            (endpoints/display/production_plan_display_api.py)
#          - Depends on db_initializer and db; no Airflow or ClamAV dependency
#          - Requires PRODUCTION_PLAN_DISPLAY_API_PORT in .env (default 5010)
#   3.6.0  - Added production-plan-modify-api service to GROUP 10:
#          - Versioned production plan modification on port 5009
#            (endpoints/modify/production_plan_modify_api.py)
#          - Depends on db_initializer and db; no Airflow or ClamAV dependency
#          - Requires PRODUCTION_PLAN_MODIFY_API_PORT in .env (default 5009)
#   3.5.0  - Added production-plan-upload-api service to GROUP 10:
#          - Synchronous monthly production plan Excel upload on port 5008
#            (endpoints/upload/production_plan_upload_api.py)
#          - Depends on clamav, db_initializer and db; no airflow-apiserver
#            dependency (direct database writes, no DAG triggers)
#          - Requires PRODUCTION_PLAN_UPLOAD_API_PORT in .env (default 5008)
#          - Removed obsolete mft-display-api Excel upload confirmation;
#            the API can serve previously loaded database data
#   3.4.0  - Added bp-interaction-api service to GROUP 10:
#          - Interactive BP creation API on port 5006
#            (endpoints/interaction/bp_interaction_api.py)
#          - Depends on clamav (packing list upload scanning),
#            db_initializer and db; no airflow-apiserver dependency
#            (modify family, no DAG triggers)
#          - Requires BP_INTERACTION_API_PORT in .env (default 5006)
#   3.3.0  - Added bp-modify-api to GROUP 10 API services:
#          - the service was added to docker-compose.yml on 2026-12-07
#            but was missing from the staged startup, so clean builds
#            skipped it and it had to be started manually
#   3.2.0  - Dependency-order fixes + memory limits awareness:
#          - grafana moved from GROUP 5 to GROUP 9: it depends on
#            prometheus (service_healthy), which must be waited first
#          - Added health waits: postgres-exporter-mft (prometheus depends
#            on it), prometheus (grafana depends on it), airflow-worker
#            (flower depends on it)
#          - Service discovery now uses '--profile debug' so airflow-cli
#            (debug profile) is no longer silently skipped in GROUP 9
#          - docker-compose.yml now caps airflow-scheduler, airflow-worker
#            and airflow-dag-processor memory (deploy.resources.limits),
#            protecting WSL from OOM
#   3.1.0  - Updated for new docker-compose.yml:
#          - Added mft-db-initializer:1.0.0 build (Dockerfile.initializer)
#          - Added db_initializer creation group (required by airflow-init and APIs)
#          - Added API services: bp-display-api, part-history-api,
#            mft-modify-api, bp-upload-api
#          - Group order now matches depends_on conditions in compose
#          - Added health/completion waits after critical groups
#            (infra, clamav, db_initializer, airflow-init)
#          - Local images built via 'docker compose build'

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Error handling - exit on error, undefined variable, pipe failure
set -euo pipefail

# Local image names (must match docker-compose.yml defaults)
AIRFLOW_IMAGE="mft-airflow:3.0.6"
API_IMAGE="mft-api:3.12.3-slim"
DB_INIT_IMAGE="mft-db-initializer:1.0.0"

echo -e "${YELLOW}========================================${NC}"
echo -e "${YELLOW}   MFT Project Build Script v3.10.0${NC}"
echo -e "${YELLOW}   Airflow 3.0.6${NC}"
echo -e "${YELLOW}========================================${NC}"

# Global flag for automatic confirmation
AUTO_CONFIRM=false

# Function to ask user for confirmation
ask_confirmation() {
    if [ "$AUTO_CONFIRM" = true ]; then
        return 0
    fi

    local prompt=$1
    local default=${2:-n}
    local answer

    while true; do
        if [ "$default" = "y" ]; then
            echo -e -n "${YELLOW}$prompt (Y/n): ${NC}"
        else
            echo -e -n "${YELLOW}$prompt (y/N): ${NC}"
        fi

        read -r answer

        if [ -z "$answer" ]; then
            answer=$default
        fi

        case $answer in
            [Yy]* ) return 0 ;;
            [Nn]* ) return 1 ;;
            * ) echo -e "${RED}Please answer yes (y) or no (n)${NC}" ;;
        esac
    done
}

# Wait until a container becomes healthy.
# For one-shot containers (no healthcheck, e.g. init jobs) treats
# "exited with code 0" as success.
wait_for_health() {
    local container=$1
    local timeout=${2:-180}
    local elapsed=0

    echo -e "${YELLOW} Waiting for $container to become healthy (max ${timeout}s)...${NC}"

    while [ $elapsed -lt $timeout ]; do
        local status
        status=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container" 2>/dev/null || echo "missing")

        case "$status" in
            healthy)
                echo -e "\n${GREEN} $container is healthy${NC}"
                return 0
                ;;
            exited)
                local code
                code=$(docker inspect --format '{{.State.ExitCode}}' "$container" 2>/dev/null || echo "-1")
                if [ "$code" = "0" ]; then
                    echo -e "\n${GREEN} $container completed successfully (exit 0)${NC}"
                    return 0
                else
                    echo -e "\n${RED} $container exited with code $code${NC}"
                    return 1
                fi
                ;;
            missing)
                echo -e "\n${RED} Container $container not found${NC}"
                return 1
                ;;
        esac

        echo -n "."
        sleep 5
        elapsed=$((elapsed + 5))
    done

    echo -e "\n${RED} Timeout waiting for $container${NC}"
    return 1
}

# Get the actual container name for a compose service (robust, independent
# of 'docker compose config' output layout)
get_container_name() {
    local service=$1
    docker compose ps -a --format '{{.Names}}' "$service" 2>/dev/null | head -1
}

# Wait until a one-shot container (db_initializer, airflow-init) exits with code 0
wait_for_completion() {
    local container=$1
    local timeout=${2:-300}
    local elapsed=0

    echo -e "${YELLOW} Waiting for $container to complete (max ${timeout}s)...${NC}"

    while [ $elapsed -lt $timeout ]; do
        local status
        status=$(docker inspect --format '{{.State.Status}}' "$container" 2>/dev/null || echo "missing")

        if [ "$status" = "missing" ]; then
            echo -e "\n${RED} Container $container not found${NC}"
            return 1
        fi

        if [ "$status" = "exited" ] || [ "$status" = "dead" ]; then
            local code
            code=$(docker inspect --format '{{.State.ExitCode}}' "$container" 2>/dev/null || echo "-1")
            if [ "$code" = "0" ]; then
                echo -e "\n${GREEN} $container completed successfully (exit 0)${NC}"
                return 0
            else
                echo -e "\n${RED} $container failed with exit code $code${NC}"
                echo -e "${YELLOW} Check logs: docker compose logs $container${NC}"
                return 1
            fi
        fi

        echo -n "."
        sleep 5
        elapsed=$((elapsed + 5))
    done

    echo -e "\n${RED} Timeout waiting for $container to complete${NC}"
    return 1
}

# Function to check if local images exist
check_local_images_exist() {
    local airflow_exists=false
    local api_exists=false
    local db_init_exists=false

    if docker image inspect "$AIRFLOW_IMAGE" &>/dev/null; then
        airflow_exists=true
    fi

    if docker image inspect "$API_IMAGE" &>/dev/null; then
        api_exists=true
    fi

    if docker image inspect "$DB_INIT_IMAGE" &>/dev/null; then
        db_init_exists=true
    fi

    if $airflow_exists && $api_exists && $db_init_exists; then
        return 0  # All images exist
    else
        return 1  # Some images missing
    fi
}

# Function to build local images (FIRST)
build_local_images() {
    echo -e "\n${CYAN} Building local images${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

    # Check if Dockerfiles exist
    for dockerfile in Dockerfile.airflow Dockerfile.api Dockerfile.initializer; do
        if [ ! -f "./dockerfiles/$dockerfile" ]; then
            echo -e "${RED} $dockerfile not found in ./dockerfiles/!${NC}"
            exit 1
        fi
    done

    # Check if images already exist
    local should_build=true

    if check_local_images_exist; then
        echo -e "${GREEN} Local images already exist:${NC}"
        docker images --format "table {{.Repository}}\t{{.Tag}}\t{{.Size}}" | grep -E "mft-airflow|mft-api|mft-db-initializer" || true

        if ask_confirmation "Do you want to rebuild the local images?" "n"; then
            echo -e "${YELLOW} Rebuilding local images...${NC}"
            should_build=true
        else
            echo -e "${YELLOW} Skipping local image build${NC}"
            should_build=false
        fi
    else
        echo -e "${YELLOW} Local images not found or incomplete, building required...${NC}"
        should_build=true
    fi

    if [ "$should_build" = true ]; then
        # Build via docker compose so tags always match docker-compose.yml.
        # Building one service per shared image is enough:
        #   airflow-init  -> mft-airflow
        #   mft-upload-api -> mft-api
        #   db_initializer -> mft-db-initializer
        echo -e "${YELLOW}  Building $AIRFLOW_IMAGE...${NC}"
        if docker compose build --no-cache airflow-init; then
            echo -e "${GREEN}  Airflow image built successfully${NC}"
        else
            echo -e "${RED}  Failed to build Airflow image${NC}"
            exit 1
        fi

        echo -e "${YELLOW}  Building $API_IMAGE...${NC}"
        if docker compose build --no-cache mft-upload-api; then
            echo -e "${GREEN}  API image built successfully${NC}"
        else
            echo -e "${RED}  Failed to build API image${NC}"
            exit 1
        fi

        echo -e "${YELLOW}  Building $DB_INIT_IMAGE...${NC}"
        if docker compose build --no-cache db_initializer; then
            echo -e "${GREEN}  DB initializer image built successfully${NC}"
        else
            echo -e "${RED}  Failed to build DB initializer image${NC}"
            exit 1
        fi
    fi

    # Verify images were created
    echo -e "\n${GREEN} Current local images:${NC}"
    docker images --format "table {{.Repository}}\t{{.Tag}}\t{{.Size}}" | grep -E "mft-airflow|mft-api|mft-db-initializer" || echo -e "${YELLOW} No local images found${NC}"
}

# Function to check if registry images are already pulled
check_registry_images_pulled() {
    local services=("$@")
    local all_pulled=true
    local missing_images=()

    for service in "${services[@]}"; do
        local image_name
        image_name=$(docker compose config | grep -A 10 "$service:" | grep "image:" | head -1 | awk '{print $2}' | tr -d '"' || echo "")

        if [ -n "$image_name" ]; then
            if ! docker image inspect "$image_name" &>/dev/null; then
                all_pulled=false
                missing_images+=("$service ($image_name)")
            fi
        fi
    done

    if [ "$all_pulled" = true ]; then
        return 0
    else
        if [ ${#missing_images[@]} -gt 0 ]; then
            echo -e "${YELLOW} Missing images:${NC}"
            for img in "${missing_images[@]}"; do
                echo -e "  - $img"
            done
        fi
        return 1
    fi
}

# Function for sequential image pull (THEN)
pull_images_sequentially() {
    echo -e "\n${BLUE} Sequential image pull from registry${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

    # Registry-based services in dependency order (local images are built, not pulled)
    local services=(
        "postgres"
        "redis"
        "db"
        "postgres-exporter-mft"
        "loki"
        "alloy"
        "prometheus"
        "grafana"
        "clamav"
        "adminer"
    )

    if [ ! -f "docker-compose.yml" ]; then
        echo -e "${RED} docker-compose.yml not found!${NC}"
        exit 1
    fi

    # --profile debug: airflow-cli has a compose profile and is excluded
    # from 'docker compose config --services' output without it
    local available_services
    available_services=$(docker compose --profile debug config --services 2>/dev/null || echo "")

    if [ -z "$available_services" ]; then
        echo -e "${RED} Failed to get services from docker-compose.yml${NC}"
        exit 1
    fi

    local should_pull=true

    if check_registry_images_pulled "${services[@]}"; then
        echo -e "${GREEN} All registry images already exist locally${NC}"

        if ask_confirmation "Do you want to pull the latest versions anyway?" "n"; then
            echo -e "${YELLOW} Pulling latest images...${NC}"
            should_pull=true
        else
            echo -e "${YELLOW} Skipping image pull${NC}"
            should_pull=false
        fi
    else
        echo -e "${YELLOW} Some images are missing, pulling required...${NC}"
        should_pull=true
    fi

    local pulled=0
    local skipped=0
    local failed=0

    if [ "$should_pull" = true ]; then
        for service in "${services[@]}"; do
            if echo "$available_services" | grep -q "^$service$"; then
                echo -e "${YELLOW}  Pulling $service from registry...${NC}"

                if timeout 300 docker compose pull "$service" 2>/dev/null; then
                    echo -e "${GREEN} Successfully pulled $service${NC}"
                    ((pulled++))
                else
                    local exit_code=$?
                    if [ $exit_code -eq 124 ]; then
                        echo -e "${RED} Timeout while pulling $service${NC}"
                    else
                        echo -e "${RED} Failed to pull $service${NC}"
                    fi
                    ((failed++))
                fi
                echo ""
                sleep 2
            else
                echo -e "${YELLOW} Service $service not found in docker-compose.yml, skipping...${NC}\n"
                ((skipped++))
            fi
        done

        echo -e "${GREEN} Images pulled: $pulled | Skipped: $skipped | Failed: $failed${NC}"
    fi

    if [ $failed -gt 0 ]; then
        return 1
    fi
    return 0
}

# Function to create containers sequentially with user confirmation
create_containers_sequentially() {
    echo -e "\n${PURPLE} Creating containers sequentially${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

    # Groups follow depends_on order from docker-compose.yml
    local group1_infra=("postgres" "redis" "db")
    local group2_db_init=("db_initializer")
    local group3_exporters=("postgres-exporter-mft")
    local group4_logging=("loki" "alloy")
    local group5_monitoring=("prometheus")
    local group6_clamav=("clamav")
    local group7_airflow_init=("airflow-init")
    local group8_airflow_core=(
        "airflow-scheduler"
        "airflow-dag-processor"
        "airflow-worker"
        "airflow-triggerer"
        "airflow-apiserver"
    )
    # grafana depends on prometheus (service_healthy), so it is created
    # AFTER prometheus has been waited healthy in GROUP 5
    local group9_additional=("adminer" "grafana" "flower" "airflow-cli")
    local group10_api=(
        "mft-upload-api"
        "mft-display-api"
        "bp-display-api"
        "part-history-api"
        "mft-modify-api"
        "bp-upload-api"
        "bp-interaction-api"
        "bp-modify-api"
        "bp-check-list-upload-api"
        "bp-check-list-display-api"
        "bp-check-list-modify-api"
        "production-plan-upload-api"
        "production-plan-modify-api"
        "production-plan-display-api"
    )

    # --profile debug: airflow-cli has a compose profile and is excluded
    # from 'docker compose config --services' output without it
    local available_services
    available_services=$(docker compose --profile debug config --services 2>/dev/null || echo "")

    if [ -z "$available_services" ]; then
        echo -e "${RED} Failed to get services from docker-compose.yml${NC}"
        exit 1
    fi

    # Counters for statistics (declared in outer scope, updated inside create_group)
    local created=0
    local skipped=0
    local failed=0

    # Function to create a group of containers
    create_group() {
        local group_name=$1
        shift
        local group_services=("$@")

        echo -e "\n${CYAN} Group: $group_name${NC}"

        local group_list=()
        for service in "${group_services[@]}"; do
            if echo "$available_services" | grep -q "^$service$"; then
                group_list+=("$service")
            fi
        done

        if [ ${#group_list[@]} -eq 0 ]; then
            echo -e "${YELLOW} No services in this group found in docker-compose.yml${NC}"
            return 0
        fi

        echo -e "${YELLOW} Services in this group:${NC}"
        for service in "${group_list[@]}"; do
            echo -e "    - $service"
        done

        if ask_confirmation " Create this group?" "y"; then
            for service in "${group_list[@]}"; do
                echo -e "\n${BLUE} Creating container for: $service${NC}"

                # Check if container already exists
                local container_name
                container_name=$(get_container_name "$service")

                local create_result=0
                if [ -n "$container_name" ]; then
                    echo -e "${YELLOW} Container $container_name already exists${NC}"

                    if ask_confirmation "Do you want to recreate $service?" "n"; then
                        echo -e "${YELLOW} Removing old container...${NC}"
                        docker compose rm -sf "$service" 2>/dev/null || true
                        echo -e "${YELLOW} Creating new container...${NC}"

                        if docker compose up -d --no-deps "$service"; then
                            echo -e "${GREEN} Container $service recreated successfully${NC}"
                            ((created++))
                            container_name=$(get_container_name "$service")
                        else
                            create_result=1
                        fi
                    else
                        echo -e "${YELLOW} Keeping existing container${NC}"
                        ((skipped++))
                        sleep 1
                        continue
                    fi
                else
                    echo -e "${YELLOW} Creating new container...${NC}"

                    if docker compose up -d --no-deps "$service"; then
                        echo -e "${GREEN} Container $service created successfully${NC}"
                        ((created++))
                        container_name=$(get_container_name "$service")
                    else
                        create_result=1
                    fi
                fi

                if [ $create_result -ne 0 ]; then
                    echo -e "${RED} Failed to create $service${NC}"
                    ((failed++))

                    if ! ask_confirmation "Continue with next service?" "y"; then
                        echo -e "${RED} Stopping group creation${NC}"
                        return 1
                    fi
                    continue
                fi

                # Show container status
                local container_status
                container_status=$(docker inspect --format '{{.State.Status}}' "$container_name" 2>/dev/null || echo "unknown")
                echo -e "Status: ${CYAN}$container_status${NC}"

                # Wait for one-shot init containers to finish successfully
                if [ "$service" = "db_initializer" ] || [ "$service" = "airflow-init" ]; then
                    if ! wait_for_completion "$container_name" 300; then
                        echo -e "${RED} $service did not complete successfully${NC}"
                        ((failed++))
                        if ! ask_confirmation "Continue anyway?" "n"; then
                            return 1
                        fi
                    fi
                fi

                sleep 2
            done

            # After critical groups, wait until containers are healthy
            # (next groups depend on them via service_healthy)
            for service in "${group_list[@]}"; do
                local container_name
                container_name=$(get_container_name "$service")

                if [ -z "$container_name" ]; then
                    continue
                fi

                case "$service" in
                    postgres|redis|db|postgres-exporter-mft|prometheus|clamav|airflow-worker|airflow-apiserver)
                        if docker ps --format '{{.Names}}' | grep -q "^${container_name}$"; then
                            if ! wait_for_health "$container_name" 300; then
                                echo -e "${RED} $service failed to become healthy${NC}"
                                if ! ask_confirmation "Continue anyway?" "n"; then
                                    return 1
                                fi
                            fi
                        fi
                        ;;
                esac
            done
        else
            echo -e "${YELLOW} Skipping group: $group_name${NC}"
            for service in "${group_list[@]}"; do
                ((skipped++))
            done
        fi
        echo ""
        return 0
    }

    # Create groups in dependency order
    create_group "Infrastructure (postgres, redis, db)" "${group1_infra[@]}"
    create_group "DB Initializer (db_initializer)" "${group2_db_init[@]}"
    create_group "Exporters (postgres-exporter-mft)" "${group3_exporters[@]}"
    create_group "Logging (loki, alloy)" "${group4_logging[@]}"
    create_group "Monitoring (prometheus)" "${group5_monitoring[@]}"
    create_group "ClamAV (clamav)" "${group6_clamav[@]}"
    create_group "Airflow Init (airflow-init)" "${group7_airflow_init[@]}"
    create_group "Airflow Core (scheduler, dag-processor, worker, triggerer, apiserver)" "${group8_airflow_core[@]}"
    create_group "Additional (adminer, grafana, flower, airflow-cli)" "${group9_additional[@]}"
    create_group "API Services (upload, display, modify, history, interaction)" "${group10_api[@]}"

    echo -e "\n${GREEN} Container creation summary:${NC}"
    echo -e "  Created: $created | Skipped: $skipped | Failed: $failed"

    if [ $failed -gt 0 ]; then
        return 1
    fi
    return 0
}

# Function to test display-api specifically
test_display_api() {
    echo -e "\n${PURPLE} Testing mft-display-api service${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

    if ! docker ps --format '{{.Names}}' | grep -q "^mft_display_api$"; then
        echo -e "${RED} Display API container (mft_display_api) is not running${NC}"

        if ask_confirmation "Do you want to create mft-display-api now?" "y"; then
            echo -e "${YELLOW} Checking dependencies for mft-display-api...${NC}"

            if ! docker ps --format '{{.Names}}' | grep -q "^mft_db$"; then
                echo -e "${YELLOW} Dependency mft_db is not running, creating it first...${NC}"
                docker compose up -d db
                wait_for_health "mft_db" 120 || true
            fi

            echo -e "${YELLOW} Creating mft-display-api container...${NC}"
            if docker compose up -d mft-display-api; then
                echo -e "${GREEN} Display API created successfully${NC}"
            else
                echo -e "${RED} Failed to create display-api${NC}"
                return 1
            fi
        else
            echo -e "${YELLOW} Skipping display-api creation${NC}"
            return 1
        fi
    fi

    # Test display-api health
    echo -e "\n${YELLOW} Testing mft-display-api health...${NC}"
    local max_attempts=30
    local attempt=1

    while [ $attempt -le $max_attempts ]; do
        if curl -s -f "http://localhost:5003/api/mft/display/health" &>/dev/null; then
            echo -e "${GREEN} Display API is healthy!${NC}"
            break
        else
            echo -n "."
            sleep 2
            attempt=$((attempt + 1))
        fi
    done

    if [ $attempt -gt $max_attempts ]; then
        echo -e "\n${RED} Display API health check failed${NC}"
        echo -e "${YELLOW} Check logs: docker compose logs mft-display-api${NC}"
    fi

    echo -e "\n${YELLOW} Recent mft-display-api logs:${NC}"
    docker compose logs --tail=20 mft-display-api

    echo -e "\n${CYAN}GET /api/mft/display/health${NC}"
    curl -s "http://localhost:5003/api/mft/display/health" || echo -e "${RED} Failed to connect${NC}"
    echo ""
}

# Function to check required tools
check_prerequisites() {
    echo -e "\n${YELLOW} Checking required tools...${NC}"
    local missing_tools=0

    if ! command -v docker &> /dev/null; then
        echo -e "${RED} Docker is not installed!${NC}"
        missing_tools=1
    else
        echo -e "${GREEN} Docker found: $(docker --version 2>/dev/null | head -1)${NC}"
    fi

    if ! docker compose version &> /dev/null; then
        echo -e "${RED} Docker Compose is not installed!${NC}"
        missing_tools=1
    else
        echo -e "${GREEN} Docker Compose found${NC}"
    fi

    if ! command -v curl &> /dev/null; then
        echo -e "${YELLOW} curl is not installed (needed for API testing)${NC}"
    fi

    if [ ! -f ".env" ]; then
        echo -e "${YELLOW} .env file not found, will use defaults from docker-compose.yml${NC}"
    fi

    local available_space
    available_space=$(df -BG . | awk 'NR==2 {print $4}' | sed 's/G//')
    if [ "$available_space" -lt 10 ]; then
        echo -e "${YELLOW} Warning: Less than 10GB disk space available (${available_space}GB)${NC}"
    fi

    if [ $missing_tools -eq 1 ]; then
        exit 1
    fi
}

# Function to show available services and useful commands
show_next_steps() {
    echo -e "\n${PURPLE} Available services:${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "  Airflow API:                 ${GREEN}http://localhost:8080${NC}"
    echo -e "  BP Display API:              ${GREEN}http://localhost:5000${NC}"
    echo -e "  Part History API:            ${GREEN}http://localhost:5001${NC}"
    echo -e "  MFT Upload API:              ${GREEN}http://localhost:5002${NC}"
    echo -e "  MFT Display API:             ${GREEN}http://localhost:5003${NC}"
    echo -e "  MFT Modify API:              ${GREEN}http://localhost:5004${NC}"
    echo -e "  BP Upload API:               ${GREEN}http://localhost:5005${NC}"
    echo -e "  BP Interaction API:          ${GREEN}http://localhost:5006${NC}"
    echo -e "  BP Modify API:               ${GREEN}http://localhost:5007${NC}"
    echo -e "  BP Checklist Upload API:     ${GREEN}http://localhost:5011${NC}"
    echo -e "  BP Checklist Display API:    ${GREEN}http://localhost:5012${NC}"
    echo -e "  BP Checklist Modify API:     ${GREEN}http://localhost:5013${NC}"
    echo -e "  Production Plan Upload API:  ${GREEN}http://localhost:5008${NC}"
    echo -e "  Production Plan Modify API:  ${GREEN}http://localhost:5009${NC}"
    echo -e "  Production Plan Display API: ${GREEN}http://localhost:5010${NC}"
    echo -e "  BP Monitoring API:           ${GREEN}http://localhost:5014${NC}"
    echo -e "  Grafana:                     ${GREEN}http://localhost:3000${NC} (admin/grafana)"
    echo -e "  Prometheus:                  ${GREEN}http://localhost:9090${NC}"
    echo -e "  Loki:                        ${GREEN}http://localhost:3100${NC}"
    echo -e "  Adminer:                     ${GREEN}http://localhost:8081${NC}"
    echo -e "  Flower:                      ${GREEN}http://localhost:5555${NC}"

    echo -e "\n${PURPLE} Useful commands:${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "  View all containers (even stopped):  ${GREEN}docker compose ps -a${NC}"
    echo -e "  View all logs:                       ${GREEN}docker compose logs -f${NC}"
    echo -e "  View single service logs:            ${GREEN}docker compose logs -f <service-name>${NC}"
    echo -e "  Test upload-api:                     ${GREEN}curl -F 'file=@data.xlsx' http://localhost:5002/api/mft/upload${NC}"
    echo -e "  Test display-api:                    ${GREEN}curl http://localhost:5003/api/mft/display/health${NC}"
    echo -e "  Test modify-api:                     ${GREEN}curl http://localhost:5004/api/mft/modify/health${NC}"
    echo -e "  Test part-history-api:               ${GREEN}curl http://localhost:5001/api/part/history/health${NC}"
    echo -e "  Test bp-display-api:                 ${GREEN}curl http://localhost:5000/api/bp/display/health${NC}"
    echo -e "  Test bp-upload-api:                  ${GREEN}curl http://localhost:5005/api/bp/upload/health${NC}"
    echo -e "  Test bp-interaction-api:             ${GREEN}curl http://localhost:5006/api/bp/interaction/health${NC}"
    echo -e "  Test bp-modify-api:                  ${GREEN}curl http://localhost:5007/api/bp/modify/health${NC}"
    echo -e "  Test bp-check-list-upload-api:       ${GREEN}curl http://localhost:5011/api/bp/checklist/health${NC}"
    echo -e "  Test bp-check-list-display-api:      ${GREEN}curl http://localhost:5012/api/bp/checklist/display/health${NC}"
    echo -e "  Test bp-check-list-modify-api:       ${GREEN}curl http://localhost:5013/api/bp/checklist/modify/health${NC}"
    echo -e "  Test production-plan-upload-api:     ${GREEN}curl http://localhost:5008/api/production-plan/upload/health${NC}"
    echo -e "  Test production-plan-modify-api:     ${GREEN}curl http://localhost:5009/api/production-plan/modify/health${NC}"
    echo -e "  Test production-plan-display-api:    ${GREEN}curl http://localhost:5010/api/production-plan/display/health${NC}"
    echo -e "  Test bp-monitoring-api:              ${GREEN}curl http://localhost:5014/api/bp/monitoring/health${NC}"
    echo -e "  Test Loki:                           ${GREEN}curl http://localhost:3100/ready${NC}"
    echo -e "  Test Alloy:                          ${GREEN}curl http://localhost:12345/ready${NC}"
    echo -e "  Enter airflow apiserver:             ${GREEN}docker exec -it airflow_apiserver bash${NC}"
    echo -e "  Enter airflow-cli:                   ${GREEN}docker compose run --rm airflow-cli${NC}"
    echo -e "  Enter database:                      ${GREEN}docker exec -it mft_db psql -U mft_user -d mft_db${NC}"
    echo -e "  Enter postgres:                      ${GREEN}docker exec -it airflow_db psql -U admin -d airflow${NC}"
    echo -e "  Enter redis:                         ${GREEN}docker exec -it airflow_redis redis-cli${NC}"
    echo -e "  Enter clamav:                        ${GREEN}docker exec -it clamav bash${NC}"
    echo -e "  Stop everything:                     ${GREEN}docker compose down${NC}"
    echo -e "  Stop everything (with volumes):      ${GREEN}docker compose down -v${NC}"
    echo -e "  Create single service:               ${GREEN}docker compose up -d <service-name>${NC}"
    echo -e "  Rebuild single service:              ${GREEN}docker compose up -d --build <service-name>${NC}"
    echo -e "  Check service status:                ${GREEN}docker compose ps <service-name>${NC}"
}

# If the --show-steps argument is passed, we show only the steps and exit
if [[ "${1:-}" == "--show-steps" ]]; then
    show_next_steps
    exit 0
fi

# Main script logic
main() {
    local exit_code=0

    local start_time
    start_time=$(date +%s)

    local SKIP_PULL=false
    local SKIP_BUILD=false
    local SKIP_CREATE=false
    local TEST_DISPLAY=false
    local CREATE_ONLY=""

    while [[ $# -gt 0 ]]; do
        case $1 in
            --skip-pull)
                SKIP_PULL=true
                shift
                ;;
            --skip-build)
                SKIP_BUILD=true
                shift
                ;;
            --skip-create)
                SKIP_CREATE=true
                shift
                ;;
            --yes|-y)
                AUTO_CONFIRM=true
                shift
                ;;
            --test-display)
                TEST_DISPLAY=true
                shift
                ;;
            --create-only)
                CREATE_ONLY="$2"
                shift 2
                ;;
            --help)
                echo "Usage: $0 [options]"
                echo "Options:"
                echo "  --skip-pull           Skip pulling images from registry"
                echo "  --skip-build          Skip building local images"
                echo "  --skip-create         Skip container creation"
                echo "  --create-only SERVICE Create only specific service"
                echo "  --test-display        Test display-api service"
                echo "  --yes, -y             Automatic yes to all prompts"
                echo "  --help                Show this help message"
                exit 0
                ;;
            *)
                echo -e "${RED} Unknown option: $1${NC}"
                exit 1
                ;;
        esac
    done

    check_prerequisites

    if [ "$TEST_DISPLAY" = true ]; then
        test_display_api
        exit $?
    fi

    if [ -n "$CREATE_ONLY" ]; then
        echo -e "\n${CYAN} Creating single service: $CREATE_ONLY${NC}"
        docker compose up -d "$CREATE_ONLY"
        docker compose ps "$CREATE_ONLY"
        exit $?
    fi

    # STAGE 1: Build local images (FIRST, before any 'up')
    if [ "$SKIP_BUILD" = false ]; then
        build_local_images
    else
        echo -e "\n${YELLOW} Image build skipped${NC}"
    fi

    # STAGE 2: Sequential pull of registry images
    if [ "$SKIP_PULL" = false ]; then
        if pull_images_sequentially; then
            echo -e "${GREEN} All images pulled successfully${NC}"
        else
            echo -e "${YELLOW} Some images failed to pull, but continuing...${NC}"
            exit_code=1
        fi
    else
        echo -e "\n${YELLOW} Image pull skipped${NC}"
    fi

    # STAGE 3: Create containers sequentially in dependency order
    if [ "$SKIP_CREATE" = false ]; then
        if create_containers_sequentially; then
            echo -e "${GREEN} All containers created successfully${NC}"
        else
            echo -e "${YELLOW} Some containers failed to create, but continuing...${NC}"
            exit_code=1
        fi
    else
        echo -e "\n${YELLOW} Container creation skipped${NC}"
    fi

    local end_time
    end_time=$(date +%s)
    local duration=$((end_time - start_time))

    echo -e "\n${GREEN}========================================${NC}"
    if [ $exit_code -eq 0 ]; then
        echo -e "${GREEN} All operations completed successfully!${NC}"
    else
        echo -e "${YELLOW} Operations completed with warnings!${NC}"
    fi
    echo -e "${GREEN} Execution time: ${duration} seconds${NC}"
    echo -e "${YELLOW}========================================${NC}"

    show_next_steps

    return $exit_code
}

# Run main function with command line arguments
main "$@"
