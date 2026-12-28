# Distributed Multi-Agent Execution Platform

Resume a workflow after failure: durable DAG execution, approval waits, effect reconciliation. Which operations are safe to repeat?

## First release
- Versioned agents (schemas, permitted tools, limits), DAG up to 20 nodes
- Temporal-style durable execution: activities for model/tool/write calls
- Stable effect keys, receipt lookup, needs_reconciliation state
- Approval bound to exact artifact revision, 24h expiry

## Reference workflow
Research + metrics -> draft -> reviewer approval -> publish to mock outbox; kill publisher after accept, recover via receipt.

---
Private portfolio project. Spec: GenAI Project Specifications (2026-12-29). Build order across portfolio: llm-eval-platform -> ai-sre-agent -> multi-agent-execution (with Aegis) -> llm-gateway.
