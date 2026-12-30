# SLP batch closeout backlog, 2026-12-30 (+07)
Evidence: job 85b1c404821c at 17:32:55, Telegram 33042, REVIEWING 15/15 repo instead of 8/8 batch. Silent 17:38 and 17:44. No delivery failure evidenced. No runtime edits.
- P0 Bind batch ID to expected thread/run IDs and final suite, never repo totals.
- P0 Durable review queue when last worker exits; wake independent reviewer, no self-acceptance. Surface missing review after 10 min.
- P0 Emit one evidenced summary per batch/revision including pass/fail/skip and activation state, distinct from worker transition. Persist delivery receipt, retry failures, reconcile ambiguous sends.
- P1 Start scheduler with first wave and recover after restart. Test empty active set and outstanding ready items.
- P1 Replay 8 of 15 threads, skipped tests, failed delivery, delayed reviewer and duplicate ticks. Verify no false DONE, no duplicate report, no deploy.
