# ADR-004: Classification work is derived from state, not a second queue

**Status:** accepted

## Context
After apply, a record may need (re)classification: new content, a content edit, or a new taxonomy
version. The obvious design enqueues a "classify" message. But then the queue and the record can
disagree. A message can be in flight for content that has since been edited, a taxonomy change
must enqueue millions of messages, and a crash loses or duplicates work.

## Decision
`record_sync.classify_state` *is* the work queue: `pending | done | failed | skipped_budget`. Apply
sets `pending` when content changes. A taxonomy change is one `UPDATE … SET classify_state='pending'`.
The classifier leader reads pending rows (with a loose index scan to find active tenants), claims
them with `claimed_until`, and writes results with a guard:
`WHERE content_hash = $h AND (SELECT taxonomy_version …) = $tv`. A result for stale content is
discarded, and the row stays pending for the new content (I7).

## Consequences
+ Restart-safe: a crash loses only in-memory buffers, and claims expire.
+ Reconcilable: "how much work is left" is a `count(*)`.
+ Stale LLM answers can never attach to edited text (`TestStaleResultDiscarded`).
+ The provider deadline is ClaimTTL − 5s, so a claim can't expire while its call is still running.
− A single leader dispatches all classification. Dispatch is cheap and the LLM is the bottleneck.
  If it weren't, the leader could shard by tenant hash.
