.PHONY: help dev test
help:
	@echo "make dev    build and run on 127.0.0.1:8002 (settings in .env, see .env.example)"
	@echo "make test   end to end against fake jobdata, app and model"

dev:
	docker compose up --build
test:
	uv run python tests/test_agent.py
