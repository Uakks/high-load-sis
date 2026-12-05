# SIS #4 measured artifacts

The [SIS #4 report](../docs/SIS4_REPORT.md) summarizes the December 5 runs. The `load_k8s_*.json` summaries cover the initial baseline, medium and target, the tuned baseline, and the tuned target, including each of its four concurrent load processes. The two `k8s_*_telemetry.txt` snapshots capture CPU, HPA, database and Kafka observations. `k8s_freshness.json` contains the 40 post-load Redis visibility samples.

The `p99_*.json` summaries cover the six Go follow-up trials using the control, conditional SQL upsert, and increased PostgreSQL CPU quota. They include end-to-end and server-side timing percentiles and sample counts. [p99 results](../docs/SIS4_REPORT.md#p99-optimization-follow-up) · [Follow-up telemetry](k8s_p99_telemetry.txt)

Generate another measurement from a running leaderboard API:

```bash
python load_test.py --writes 5000 --reads 2000 --duration 60 --inflight 500 --label target
python analyze_load.py artifacts/load_target.json
```

The benchmark writes `load_target.json` with the run configuration, request counts, achieved throughput and successful-request percentiles. `load_target.csv` contains individual issued request outcomes and stays local by default. The analyzer writes `bottlenecks_target.md` from the summary. Use a distinct `--label` to retain repeated trials in the same directory.
