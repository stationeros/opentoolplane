# Mental clarity demo

This demo is meant to answer one question quickly:

> What does OpenToolplane actually do for an agent system?

It shows three core behaviors:

1. **Caching for readonly tools**: the same read does not hit the downstream API twice.
2. **Idempotency for mutating tools**: the same write does not create a duplicate side effect.
3. **Background jobs with webhooks**: slow work is accepted immediately and delivered later.

## Run it

Start the stack:

```bash
docker compose up --build
```

In another terminal:

```bash
python examples/clarity_demo.py
```

## What to look for

- the second catalog read should show `cache_hit: true`
- the mock provider should report `catalog_calls: 1`
- the second order create should show `idempotent_replay: true`
- the mock provider should report `orders_calls: 1`
- the reports job should be `accepted` first and `completed` later
- the webhook receiver should show one callback event

## Why this demo works

It does not ask the user to infer anything from architecture diagrams. It proves that OpenToolplane absorbs execution concerns that would otherwise live inside each agent workflow.
