acceptance: v2.0 Independent evidence gate on current revision, attempt, thread, run, build and check artifacts. Reject missing, stale, symlink, mismatch, unsupported, self review. Never auto-DONE.
Prerequisites: none. Test python3 -m unittest discover -s tests -p test_v2_acceptance.py -v including negative cases. Follow 00-contract.md.
