# AGENTS.md

Instructions for AI agents working in this repo.

## Answering questions

Every answer must carry the actionable context of the problem, not just the
concept. When Marko asks "what is X?", assume he is about to place or use X
in the current task, and the answer must state where it lands:

- which file and class/record it belongs in,
- which component/field/method it becomes,
- which test consumes it.

An explanation that omits its placement is incomplete — he should never
have to guess where something goes. If placement is genuinely ambiguous,
offer the options with pros/cons instead of staying silent about it.

Example: explaining the Kafka "error frame" is incomplete without stating
that, in this repo, it is added as the `errorResponse` component of the
`Requests.ApiVersionsV4Exchange` fixture record (`"00000006" + "67890abc" +
"0023"` — size 6, correlation id, error 35) and asserted byte-for-byte in
`ClientTest`'s error-path test.
