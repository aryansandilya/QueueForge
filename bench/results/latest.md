# Benchmark 20270101T182145Z (synthetic)

| config | slots | API submit jobs/s | drain completed jobs/s | drain s | backlog wait p50 / p95 / p99 ms | exec p50 / p95 ms | retry rate | failure rate |
|---|---|---|---|---|---|---|---|---|
| 1x4 | 4 | 86.12 | 92.27 | 21.675 | 21988.5 / 23239.0 / 23435.62 | 28.0 / 32.0 | 6.0% | 0.0% |
| 1x16 | 16 | 83.99 | 147.98 | 13.515 | 18308.0 / 23563.05 / 24087.62 | 37.0 / 45.0 | 6.0% | 0.0% |
| 2x16 | 32 | 87.57 | 202.46 | 9.879 | 15633.0 / 22545.0 / 22962.48 | 49.0 / 71.0 | 6.0% | 0.0% |

Environment: {"platform": "Linux-6.18.44-fc-v5796-x86_64-with-glibc2.39", "processor": "x86_64", "logical_cpus": 2, "physical_cpus": 2, "memory_gb": 7.8, "python": "3.13.18", "postgres": "16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)", "redis": "7.0.15", "note": "API, scheduler, workers, PostgreSQL and Redis all ran on this single machine."}
