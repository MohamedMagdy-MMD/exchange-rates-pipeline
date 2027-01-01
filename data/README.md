# Exchange rates

[Open rates.json](sample/rates.json) · [Full setup](../README.md#run-locally) · [Operations](../docs/operations.md)

12 synthetic observations in [Frankfurter](https://api.frankfurter.dev/v2/rates) response format, for a seven-day window ending 2025-01-07. The example deliberately omits three days. Prices are invented for testing.

## Data dictionary

Field | Type | Meaning
--- | --- | ---
date | ISO date | Observation day, YYYY-MM-DD
base | string | EUR, one unit of the base currency
quote | string | USD, GBP or JPY
rate | number | Positive finite quote units per EUR

## Check the sample offline

From the repository root with Python 3.12 or newer, run the following without credentials or services.

```sh
python data/check_sample.py
```

The composite key is (date, base, quote). The project validator accepts this sparse week and must reject a duplicate. Missing an entire currency fails coverage.

## Reproduce the pipeline checks

Use a fresh virtual environment and Docker with Linux containers. Run from the repository root. The commands below exercise the project independently of the small sample.

```sh
python -m pip install PyYAML==6.0.3
python -m unittest discover -s tests -v
python tests/run_stack.py
```

The isolated stack checks DAG wiring, warehouse consistency and replay. The daily pipeline fetches its own dates. Do not treat this fixed window as current market data.
