PYTHON ?= .venv/bin/python

.PHONY: install test backend worker frontend

install:
	python3 -m venv .venv
	.venv/bin/pip install -e './backend[dev]'
	npm --prefix frontend install

test:
	cd backend && ../.venv/bin/python -m pytest

backend:
	cd backend && ../.venv/bin/uvicorn app.main:app --port 8000

worker:
	cd backend && ../.venv/bin/python -m app.worker

frontend:
	npm --prefix frontend run dev
