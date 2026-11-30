# Lệnh hằng ngày. Gõ `make help` để xem.
# Trên server: chỉ người làm hạ tầng chạy down/clean (xem docs/quy-tac-dung-chung.md).
SHELL := /bin/bash
DC := docker compose
# make up p=core,observability  -> chỉ bật các nhóm đó
ifdef p
export COMPOSE_PROFILES := $(p)
endif

.DEFAULT_GOAL := help
.PHONY: help env build up down restart ps logs test clean urls

help: ## Liệt kê lệnh
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'
	@echo "  Tham số: p=<nhóm,...>  s=<service>"

env: ## Sinh .env + secrets/ (mật khẩu, khoá) — không ghi đè giá trị đã có
	@bash infra/scripts/tao-env.sh

build: env ## Build image tự dựng (Spark, Airflow, Superset)
	$(DC) build

up: env ## Bật hệ thống (mặc định mọi nhóm trong COMPOSE_PROFILES của .env)
	$(DC) up -d --build --remove-orphans
	@$(MAKE) --no-print-directory ps

down: ## Tắt, GIỮ dữ liệu
	$(DC) down

restart: ## Khởi động lại một service: make restart s=trino
	$(DC) restart $(s)

ps: ## Trạng thái các service
	@$(DC) ps -a --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'

logs: ## Xem log: make logs s=trino
	$(DC) logs -f --tail=200 $(s)

test: ## Kiểm hệ thống thông suốt (11 bài kiểm)
	@python3 infra/scripts/kiem-tra/kiem_tra.py

urls: ## Địa chỉ các giao diện (qua ssh tunnel)
	@sed -n '/^| Cổng/,/^$$/p' infra/README.md

clean: ## XOÁ SẠCH mọi dữ liệu (volume). Hỏi xác nhận.
	@read -p "Xoá TOÀN BỘ dữ liệu (bảng Iceberg, DB, Kafka, log...)? Gõ 'xoa het' để xác nhận: " a; \
	 [ "$$a" = "xoa het" ] && $(DC) --profile '*' down -v --remove-orphans || echo "Đã huỷ."
