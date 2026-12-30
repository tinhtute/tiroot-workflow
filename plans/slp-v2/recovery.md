recovery: v2.0 Fake clock stall detection, bounded backoff max two retries for confirmed transient failures only. Unknown launch, running, waiting and sensitive tasks escalate not duplicate.
Prerequisites: none. Test python3 -m unittest discover -s tests -p test_v2_recovery.py -v including negative cases. Follow 00-contract.md.
