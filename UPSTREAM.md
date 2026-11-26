# Upstream proposal: supported native progress-card transport

Related existing discussion: [Feishu live process UI #135982](https://github.com/NousResearch/hermes-agent/issues/135982), [Feishu card interaction/streaming #7675](https://github.com/NousResearch/hermes-agent/issues/7675), and [native thinking-process surface #159958](https://github.com/NousResearch/hermes-agent/issues/159958).

This reference implementation currently needs private transport wrappers and is not eligible for catalog admission under rule 9. It is being shared to make the requested public extension point concrete, not to request an exception to the rule.

Desired behavior:

- Initial processing-state card before the first model-generated progress message; no extra model request.
- Already-approved native reasoning/commentary/tool progress, in original order, within collapsible CardKit cards.
- Preserve full process content using continuation cards when needed.
- Separate final response quoting the actual triggering request, even in a thread or after a confirmed redirect.
- Correct per-chunk receipts for final edits, partial failures and deletion of obsolete tails.
- No confusion between process-card delivery and final-answer obligations.

Suggested public contract (exact API naming is intentionally left to maintainers):

1. Request-scoped processing start/completion/cancellation, with profile/chat/thread identity.
2. Outgoing native message purpose after display-policy and formatting decisions: process, unsealed draft, completed final, approval/media/other.
3. Stable send/edit/delete semantics, and an explicit way to return virtual process handles with underlying real platform receipts.
4. Final-delivery integration that preserves the native ledger and distinguishes confirmed, rejected, partial and unknown outcomes.
5. Idempotent profile-scoped registration/unregistration so reconnecting multiplexed profiles cannot stack wrappers.

A raw `on_stream_delta` observer is useful for preview, but cannot alone identify policy-approved process output, complete-final boundaries, queued/redirected request ownership or durable final receipts. Mapping every raw delta to a public card would change content controls and risk leaking drafts or duplicating finals.

A native enhancement to the bundled Feishu adapter would also solve the use case. We are open to replacing the private wrapper experiment with a supported public path rather than publishing competing bundled-adapter forks in the catalog.
