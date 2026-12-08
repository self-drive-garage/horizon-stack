# Replay provenance

Replay removes device and actuation components before constructing the graph.
Source records receive new runtime message IDs and mapped runtime timestamps;
downstream processing produces new results.

Every replay source also publishes `/runtime/replay-provenance`. Each bounded
batch carries the full original `MessageMeta`, parent session ID, and verified
parent manifest and MCAP SHA-256 hashes. The recorder joins the batch to that
accepted invocation's ordered output IDs and stores the exact new message ID
for every original record. This covers images, operator input, encoder feedback,
authority, action stages and JSON sources. Missing invocation/provenance evidence
is reported as collection loss; no parent mapping is guessed.

Historical action acknowledgements remain evidence from the parent run. Their
parent candidate references are preserved in the provenance mapping; they are
not changed to IDs of newly computed candidates. The replayed action's local
`candidate_message_id` is absent. Export supervised labels from the original
session. A cross-session adapter that validates original decisions against
recomputed observations/actions is not implemented. Keep parent recordings and
replay descendants together when splitting training and evaluation data.

The mapping topic and `__replay_provenance` output port are reserved. Replay
preparation rejects deployments that already use them rather than overwriting
user-defined topics.
