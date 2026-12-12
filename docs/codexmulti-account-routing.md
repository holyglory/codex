# CodexMulti account routing

A chat keeps its local ID, saved history, completed tool results, model settings,
and usage lineage when its selected account changes. The next provider request
uses a new thread/session ID and prompt-cache key, a new connection, and no prior
`previous_response_id` or `x-codex-turn-state`. Returning to an earlier account
also starts a new provider route. Reusing the same account preserves its route.
An explicitly omitted prompt-cache key remains omitted.

For eligible managed ChatGPT profiles with automatic selection enabled, two
consecutive `server_is_overloaded` rejections that each advise waiting more than
300 seconds trigger account failover. The first retry delay is respected. The
second rejection triggers selection of another eligible profile before another
long wait, including when HTTP transport retries would otherwise hide the
rejection. The rejected accounts are excluded from further selection within the
same turn. The consecutive-rejection counter survives a failed turn resumed in
the same loaded chat/account; another provider outcome or account transition
clears it.

This applies to foreground sampling and required automatic compaction. Optional
background compaction, startup prewarm, and memory work do not trigger it. An
attempt that has begun producing output is not replayed on another account. A
bare `response.created` acknowledgement followed by an overload rejection does
not count as output; this matches the observed provider failure sequence. Quota
failover retains its existing stricter accepted-response boundary.
Process pins, disabled automatic selection, authentication boundaries, and an
unavailable backup keep the existing retry/error behavior. Existing profile
eligibility, account priorities, and global capacity-penalty policy still apply.

A new client routing identity clears client-controlled affinity. OpenAI still
selects the actual backend; this behavior does not prove a different physical
backend is chosen or guarantee that another account avoids overload.
