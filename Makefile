PYTHON ?= .venv/bin/python

.PHONY: install test backend frontend

install:
	python3 -m venv .venv
	.venv/bin/pip install -e './backend[dev]'
	npm --prefix frontend install

test:
	cd backend && ../.venv/bin/python -m pytest

backend:
	cd backend && ../.venv/bin/uvicorn app.main:app --reload --port 8000

frontend:
	npm --prefix frontend run dev
