# Reproduce the seeded benchmark

From the repository root, install the project with `python -m pip install -e .`, then run:

```sh
python scripts/benchmark.py --rows 50000 --repeat 3
```

The generator uses seed 20261204. Each 50,000-row case expects 1,000 inserts, 2,500 updates, 1,000 deletes, and 46,500 unchanged rows. The script times separate CLI processes, including Python startup and local I/O, and independently compares replayed Parquet against the target. Results depend on the local machine and are not production throughput. A completed performance run of this revision is not required to use the demo or tests.
