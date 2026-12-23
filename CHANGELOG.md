## 0.1.0

- First release.
- `ChatRoom`: optimistic sends, ordered outbox with backoff retries,
  pause/resume, failed-message retry and discard.
- Idempotent `upsert` of realtime updates, tombstones, receipts with
  `markStatus` and `markUpTo`.
- Keyset pagination with `loadOlder`.
- `OutboxStorage` for unsent messages across restarts.
- `TypingThrottle`.
