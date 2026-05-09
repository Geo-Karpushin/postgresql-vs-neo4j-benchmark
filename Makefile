.PHONY: help cleanup-db test-small test-medium test-large test-all test-write-throughput clear-results docker-up docker-down view test-all-n charts analyze

help:
	@echo "Доступные команды:"
	@echo ""
	@echo "=== Основные ==="
	@echo "  make cleanup-db       - Очистка баз данных + drop caches"
	@echo "  make clear-results    - Полная очистка результатов"
	@echo ""
	@echo "=== Тестирование ==="
	@echo "  make test-small       - Тестирование на SMALL датасете (full mode)"
	@echo "  make test-medium      - Тестирование на MEDIUM датасете"
	@echo "  make test-large       - Тестирование на LARGE датасете"
	@echo "  make test-count-only  - Тестирование в режиме count-only (только время вычисления)"
	@echo "  make test-write-throughput - Отдельный тест пропускной способности записи"
	@echo ""
	@echo "=== Docker ==="
	@echo "  make docker-up        - Запуск всех сервисов Docker"
	@echo "  make docker-down      - Остановка Docker"
	@echo ""
	@echo "=== Анализ результатов ==="
	@echo "  make charts           - Генерация стандартных графиков (make_bench_charts.py)"
	@echo "  make analyze          - Комплексный анализ + dashboard + текстовый отчёт"
	@echo "  make view n=files_num  - Просмотр последних N файлов результатов"
	@echo ""
	@echo "Используйте: make <команда>"

test-small:
	@echo "🔬 Тестирование на SMALL датасете..."
	. venv/bin/activate && python scripts/dataset_manager.py small

test-very-small:
	@echo "🔬 Тестирование на SMALL датасете..."
	. venv/bin/activate && python scripts/dataset_manager.py very-small

test-medium:
	@echo "🔬 Тестирование на MEDIUM датасете..."
	. venv/bin/activate && python scripts/dataset_manager.py medium

test-large:
	@echo "🔬 Тестирование на LARGE датасете..."
	. venv/bin/activate && python scripts/dataset_manager.py large

test-x-large:
	@echo "🔬 Тестирование на X-LARGE датасете..."
	. venv/bin/activate && python scripts/dataset_manager.py x-large

test-xx-large:
	@echo "🔬 Тестирование на XX-LARGE датасете..."
	. venv/bin/activate && python scripts/dataset_manager.py xx-large

test-all:
	@echo "🔬 Тестирование на всех датасетах..."
	. venv/bin/activate && python scripts/dataset_manager.py

test-write-throughput:
	@echo "✍️  Тест пропускной способности записи на нескольких размерах и poor/medium/rich..."
	. venv/bin/activate && python scripts/write_throughput.py --size-profile varied

clear-results:
	@echo "🧹 Очистка результатов..."
	rm -rf results/*
	rm -rf data/medium data/large
	@echo "✅ Результаты очищены"
	
docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

view:
	. venv/bin/activate && python scripts/view_results.py $(n)

charts:
	@echo "Creating charts..."
	. venv/bin/activate && python scripts/make_bench_charts.py

analyze:
	@echo "Running comprehensive analysis..."
	. venv/bin/activate && python -X utf8 scripts/analyze_results.py

test-count-only:
	@echo "Running count-only benchmark (compute time without data transfer)..."
	. venv/bin/activate && python scripts/dataset_manager.py small --count-only
