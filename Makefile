PYTHON ?= python3
CARGO ?= cargo
BINARY ?= target/release/trajstore
export PYTHONDONTWRITEBYTECODE = 1

.PHONY: build test smoke check tables plan
build:
	$(CARGO) build --locked --release -p trajstore-cli
test:
	$(CARGO) test --locked --workspace --all-features
smoke:
	$(PYTHON) tools/smoke.py --binary $(BINARY)
check:
	$(PYTHON) tools/check_artifact.py
	$(PYTHON) -m unittest discover -s tests -v
tables:
	$(PYTHON) analysis/export_tables.py
	$(PYTHON) analysis/paper_plots/scripts/prepare_evidence.py
plan:
	$(PYTHON) tools/benchmark.py plan
