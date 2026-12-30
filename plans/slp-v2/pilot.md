pilot: v2.2 Wire bounded local CLI and offline end-to-end tests. Exercise DAG, failures, retry, restart, independent acceptance, retro and notifier compatibility; run full regression; document activation and rollback.
Prerequisites: retro. Test python3 -m unittest discover -s tests -p test_v2_pilot.py -v including negative cases. Follow 00-contract.md.
