# Tiroot SLP • local architecture v1

[Setup Hermes + PStack + T3 Code (Tiếng Việt)](docs/setup-pstack.md)
Architecture and execution contract, not a running autonomous controller. Keep the existing notifier intact. Entry: plans/slp/00-contract.md. T3 transport: docs/t3-v1.md.

Human → Quả Quả (intent, safety, acceptance) → Lead (integration and dependency decisions; Harison is proposed, not connected) → Pi peers in T3 (one writer per scope; independent read-only reviewer). Routine observes transitions only. PStack supplies engineering playbooks, not transport. No change to upstream plugins.

S0 research direct; S1 one peer + QA; S2 lead + independent review; S3 cross-project contracts and impacted-owner retest; S4 sensitive operations require explicit human approval and rollback rehearsal. Routing: sharpen/how → architect + blast-radius when coupled → implement → prove-it-works → interrogate for high risk → reflect. Escalate disputed assumptions with repro, impact and alternative; Lead records decision, informs affected owners and invalidates stale checks.

Prefer local CLI + SQLite single authoritative task store over a network broker + shared Markdown: atomic claims, no ports or remote credentials. Cost: single host. T3 owns execution state only. Lead owns business transitions. A replacement peer inherits decisions, never PASS. Monitor may notify, never accept, dispatch or deploy. Track reopen reasons, false blockers, rework and missed notifications after each batch; remove redundant steps.

