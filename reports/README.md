Results of each run, generated from the `summary.json` the `publish` step writes:

- `summary_v1.json`, `RESULTS_v1.md`: version 1 (demo scale, train 2023, test Jul-Dec 2024)
- `summary_v2.json`, `RESULTS_v2.md`: version 2 (train 2020-2022, validate 2023, test 2024)

To regenerate: `python scripts/make_results_md.py reports/summary_v2.json > reports/RESULTS_v2.md`
