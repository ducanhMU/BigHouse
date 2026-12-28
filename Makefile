# Lệnh hằng ngày. Gõ `make help` để xem.
# Trên server: up/down/clean chỉ chạy trong /opt/lakehouse; clean chỉ người làm hạ tầng (docs/quy-tac-dung-chung.md).
SHELL := /bin/bash
DC := docker compose
# make up p=core,observability  -> chỉ bật các nhóm đó
ifdef p
export COMPOSE_PROFILES := $(p)
endif

.DEFAULT_GOAL := help
.PHONY: help env volumes build up down restart ps logs test clean urls superset-dashboards

# Volume dữ liệu chính: khai `external` trong compose => `docker compose down -v` KHÔNG xoá được.
# Chỉ `make clean` (gõ xác nhận) mới xoá.
VOLS_GIU := postgres-data object-storage-data kafka-data grafana-data nifi-conf nifi-state nifi-database nifi-flowfile

# Trên server, stack chính chỉ chạy từ /opt/lakehouse. Clone cá nhân (~/lakehouse) chạy up/down sẽ
# đè lên container của cả nhóm (cùng project "lakehouse") => chặn.
define CHI_TU_OPT
	@if [ -d /opt/lakehouse ] && [ "$(CURDIR)" != "/opt/lakehouse" ]; then \
	  echo "Dừng: trên server chỉ chạy lệnh này trong /opt/lakehouse (đang ở $(CURDIR))."; \
	  echo "Thử nghiệm riêng: xem docs/quy-tac-dung-chung.md §2 (docker compose -p dev_<tên>)."; exit 1; fi
endef

help: ## Liệt kê lệnh
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'
	@echo "  Tham số: p=<nhóm,...>  s=<service>"

env: ## Sinh .env + secrets/ (mật khẩu, khoá) — không ghi đè giá trị đã có
	@bash infra/scripts/tao-env.sh

volumes: ## Tạo các volume dữ liệu chính (idempotent, giữ dữ liệu đã có)
	@for v in $(VOLS_GIU); do docker volume create lakehouse_$$v >/dev/null; done

build: env ## Build image tự dựng (Spark, Airflow, Superset)
	$(DC) build

up: env volumes ## Bật hệ thống (mặc định mọi nhóm trong COMPOSE_PROFILES của .env)
	$(CHI_TU_OPT)
	$(DC) up -d --build --remove-orphans
	@$(MAKE) --no-print-directory ps

down: ## Tắt, GIỮ dữ liệu
	$(CHI_TU_OPT)
	$(DC) down

restart: ## Khởi động lại một service: make restart s=trino
	$(DC) restart $(s)

ps: ## Trạng thái các service
	@$(DC) ps -a --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'

logs: ## Xem log: make logs s=trino
	$(DC) logs -f --tail=200 $(s)

test: ## Kiểm hệ thống thông suốt (11 bài kiểm)
	@python3 infra/scripts/kiem-tra/kiem_tra.py

superset-dashboards: ## Dựng/cập nhật 8 dashboard Superset trên gold rồi kiểm mọi chart
	@set -a; . ./.env; set +a; for f in tao_dashboard kiem_chart; do \
	  docker compose exec -T -e SUPERSET_ADMIN_USER -e SUPERSET_ADMIN_PASSWORD superset python - \
	    < infra/superset/dashboards/$$f.py || exit 1; done

urls: ## Địa chỉ các giao diện (qua ssh tunnel)
	@sed -n '/^| Cổng/,/^$$/p' infra/README.md

clean: ## XOÁ SẠCH mọi dữ liệu (volume). Hỏi xác nhận.
	$(CHI_TU_OPT)
	@read -p "Xoá TOÀN BỘ dữ liệu (bảng Iceberg, DB, Kafka, log...)? Gõ 'xoa het' để xác nhận: " a; \
	 [ "$$a" = "xoa het" ] && $(DC) --profile '*' down -v --remove-orphans \
	   && for v in $(VOLS_GIU); do docker volume rm lakehouse_$$v; done || echo "Đã huỷ."
