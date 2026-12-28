# Hermes Feishu Native Cards

Experimental Feishu/Lark progress-card adapter for Hermes Agent, version **1.1.0**.

Version 1.0.2 adds per-turn model token usage and estimated API cost next to the elapsed time on the completed progress card. Subscription usage is labelled accordingly; unknown costs are not fabricated and version 1.0.3 also displays the per-turn cost in group chats. It never reads account balance or billing history.

Version 1.0.9 streams public Codex Responses and App Server summaries and commentary into the current card, updating the same item by ID as its text arrives. Public assistant text without a phase is shown only when a following tool item in the same response or turn confirms that it is interim. The native sender still owns tools, delegation and the separate quoted answer. It adds no model calls, does not show private reasoning or backfill progress at turn completion, and keeps the existing display switches.

Version 1.1.0 distinguishes the two public text styles: direct interim commentary has a 💬 prefix, while explicitly typed public reasoning summaries are shown without an added caption. The native fallback queue retains Hermes' own progress formatting.

**This is an independent, version-coupled adapter experiment, not an official Hermes plugin or an approved Marketplace entry.** It wraps private Hermes transport methods at runtime. That conflicts with the current catalog's [no-core-override rule](https://hermes-agent.nousresearch.com/docs/developer-guide/plugins/catalog-submission). The project is published as a reference implementation while requesting a supported upstream transport extension point.

## Behavior

1. When Hermes actually starts processing an eligible message, publish an expanded “思考中” (processing/thinking) status card. This status is not model reasoning.
2. Put native, completed progress messages into the same card, in arrival order. Native edits update their original positions.
3. Preserve the full native process text across continuation cards when necessary; there is no plugin-wide total-text cutoff or oldest-message eviction.
4. At completion, close streaming and collapse the process cards, showing elapsed time.
5. Send the final answer separately, quoting the triggering message. Corrections keep confirmed message receipts, update changed chunks, and remove obsolete tail chunks.

Independent background completions handled by the session gateway get their own process card. Their final answer is delivered separately without a quote when there is no triggering chat message for that turn.

Each queued request keeps its own progress card and reply quote. Steering that reaches the running model stays on the current card. A late Feishu follow-up retains its original message ID and starts its own turn. Background delegation progress stays with the initiating card until its completion arrives.

In a direct chat, a merged forward and a direct text reply from the same sender can share one turn while the forward is still pending. The adapter holds the forward for a 2.5-second pairing window and reads the forwarded messages into its context. A successful pair uses one process-card sequence and one final reply, anchored to the instruction. If the forward has already started, the direct reply can still read its context. Ordinary messages and image-plus-text follow native batching.

With tool progress enabled, a failed tool call adds a red result line with the tool name and a short explanation when available. A terminal call with only a nonzero exit code does not add a red result line. The turn itself can still finish normally.

Failed card closes retry on the same CardKit card. After a gateway restart, a saved close request or a matching settled admission lets the adapter complete the close. Running, queued, unresolved, and pending delegated work are skipped. Error and abandoned cards have red status text. Recovery requires a receipt written by this version.

A turn that has no progress text removes its initial placeholder when delivering the final answer. Cancellation cleans an empty placeholder too. A failed initial status publish does not prevent native processing. Ambiguous publish results are not blindly republished by the plugin; the native delivery ledger remains responsible for final recovery.

The adapter does not generate reasoning, summarize tools, translate messages, add prompts, or call a model. It aggregates what Hermes already decided to expose. Unknown message purposes, approvals, commands and media retain the bundled paths. All process surfaces off means no initial process card.

## Compatibility and limitations

- Version 1.0.1 was tested on Hermes `v1.0.0` and `v1.1.1` with simulated CardKit transport, including official Feishu plugin `2.1.3` on Hermes `v1.1.1`. The original 0.7 release was tested on Hermes `v0.23.3`.
- This published version supports the **default profile**. Locally customized named-profile copies are distributed separately.
- It registers the Feishu platform factory using the bundled registration metadata, subclasses the bundled adapter, and wraps private `GatewayStreamConsumer` / `GatewayTurnProgressMixin` methods. It does not edit Hermes files on disk, but it does change their in-process method bindings.
- Both `thinking_progress` and `interim_assistant_messages` may surface similar text in some provider paths. This adapter preserves independent native messages rather than guessing that similar text is a duplicate. For commentary-only progress, use the configuration below.
- With `thinking_progress` enabled, this adapter can recover explicitly typed public Codex Responses `summary_text` when Hermes v1.1.1 suppresses the completed preview after streaming despite having no Feishu reasoning receiver. This recovery never reads generic reasoning deltas, raw reasoning or final replies; existing native progress and delegation events retain their original behavior. A runtime or provider without a typed summary may show no additional summary text. `show_reasoning` may instead prepend the last reasoning block to the final answer; it is not a separate live-card source.
- The loading image key is inherited from the upstream card layout. Availability may differ across Feishu applications; the status text and card updates do not depend on that image. See `NOTICE`.
- Network ambiguity prevents a platform-wide exactly-once guarantee. Hermes/SDK retries and delivery-ledger recovery still have their own semantics.
- The existing Feishu app needs the CardKit and messaging permissions required by the API calls below. This project does not auto-grant permissions or reauthorize your bot.

## Encouraging public progress

For model-generated text, the adapter displays the public summary and commentary events the model actually emits. If interim commentary is sparse, add a general progress-reporting instruction to your own assistant rules, for example:

> Before calling tools, briefly tell the user what you plan to do; while working, promptly share progress and next steps.
>
> 在调用工具前，先向用户简短说明接下来准备做什么；执行过程中，及时分享工作进度和安排。

This can encourage public commentary, but does not guarantee public summaries or commentary on every turn. Keep private reasoning private. No Hermes core source changes are needed.

## Installation (custom Git source; not a catalog listing)

First configure and verify the bundled Feishu channel in Hermes. Review the source and compatibility warning before installing this experimental override.

```sh
hermes plugins install Lrs-GreenBottle/hermes-feishu-native-cards
hermes gateway restart
```

For an immutable installation, append `--ref` followed by the full 40-character commit SHA published with the release (tags are not accepted by that option).

The plugin name remains `feishu-native-reasoning`; the repository name is `hermes-feishu-native-cards`. The default-profile factory replaces that profile's bundled Feishu transport registration. It uses the bundled bot credentials, connection, routing and media implementation; it is not a second WebSocket bot.

Example native display settings (merge only the relevant keys into your existing configuration):

```yaml
display:
  platforms:
    feishu:
      thinking_progress: false
      interim_assistant_messages: true
      show_reasoning: false
      streaming: false
      tool_progress: all
      tool_progress_command: false
      tool_progress_grouping: separate
```

Use `tool_progress: off` if you do not want tool entries. These are Hermes controls, not an additional plugin content policy. The status footer is off by default; an existing `plugins.entries.feishu-native-reasoning.settings.footer.status: true` enables it.

To stop using the override, disable this plugin using Hermes's plugin management, then restart the gateway to clear runtime wrappers and restore the bundled adapter.

## Data and side effects

- **Network:** Feishu CardKit entity create/update/settings calls; native Feishu messaging/reply/edit/delete and reaction calls, plus a message lookup for the contents of directly quoted merged forwards. Host/domain selection and authentication are inherited from the bundled adapter. No telemetry or extra model requests.
- **Reads:** Hermes configuration via `load_config_readonly`, the profile-scoped `HERMES_TOOL_PROGRESS_MODE` via `get_secret`, and native messages already destined for the channel.
- **Recovery state:** Private files under the profile's `state/feishu-process-cards/` directory retain card IDs, sequence numbers and the last confirmed card payload until settlement.
- **Memory:** Per-turn process text, card IDs/sequences and delivery receipts; no separate persistent conversation archive is created by this plugin.
- **Writes:** Feishu card/message changes and the existing Hermes native final-delivery ledger. Diagnostic messages go through Hermes logging.
- **No direct credential-store reads:** The plugin does not open `.env`, `auth.json`, browser data, or a keychain. Credentials remain in the bundled transport.
- No shell commands, self-updater, extra background daemon, or disk patcher is installed.

## Tests and validation

Use the Python environment of the tested Hermes checkout. Set `HERMES_CHECKOUT` to that checkout, then run:

```sh
PYTHONPATH="$HERMES_CHECKOUT" "$HERMES_CHECKOUT/venv/bin/python3" run_tests.py
hermes plugins doctor . --ci
hermes plugins validate . --json
```

`doctor` import/registration checks passing does **not** mean catalog eligibility. Catalog validation is expected to flag runtime core overrides and private interfaces; this is disclosed rather than suppressed.

The source snapshot has 232 offline regression tests, including real native consumer/ledger interfaces with mocked network, 320 deterministic state transitions, long UTF-8 text and code fences, partial failures, unknown publish results, redirect/thread ownership, cancellation and initial status timing. An assertion-based test checks the initial card exists before the first process body and that later progress uses the same message ID.

Local real-API checks additionally confirmed an initial status without model output, updating the same card, closing/folding and a separately quoted final correction. These checks were scripted, not a new real-model benchmark. No private screenshots, chat transcripts, credentials or live API receipts are committed. Neither universal model-token savings nor a fixed first-card latency is claimed.

## Upstream direction

A supported post-policy, post-format outgoing-message transport boundary would let card adapters observe request identity, native message purpose, edits/deletes and final-delivery receipts without wrapping private methods. The existing raw stream observer alone does not provide those semantics. See [UPSTREAM.md](UPSTREAM.md) for the proposed integration contract and related issues.

## 中文说明

这是飞书过程卡的独立实验实现。1.0.1 适配 Hermes v1.1.1 的委派和最终投递接口。来不及进入当前轮的追问保留原始消息，下一轮独立开卡并引用对应消息。1.0.0 给已发出的过程卡保存收尾记录，关闭失败时自动重试，网关重启后按已结束的回合记录补关。执行出错或已遗弃的卡片使用红色状态文字。最终答复仍独立发送。私聊里，同一发送者在合并转发等待期间直接引用它补充说明，读取转发成功后只执行一个回合，过程卡归在同一回合，最终答复引用说明。终端工具仅返回非零退出码时不额外标红，有明确错误时仍在原卡标红。公开版支持默认 profile。

## License

MIT. Card layout derives from `larksuite/openclaw-lark` under MIT; original attribution is retained in `LICENSE.upstream`, `NOTICE`, and `cards.py`. No affiliation or endorsement is implied.
