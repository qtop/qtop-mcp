# The contract for people and CI. Tools come from uv as they were on AS_OF; qtop comes by commit, because the
# tests need its samples, which the installed package lacks. To use your own: make test QTOP=/path/to/qtop
AS_OF ?= 2026-12-30
OLDEST = .qtop/4af82e441ccf25acac481a9c8df1bc42bf1519df
NEWEST = .qtop/03838b5ec7c3632ee3507f00069811c71e4f16dd
QTOP ?= $(NEWEST)
UV = uv run -q --no-project --exclude-newer $(AS_OF)
PYTEST = $(UV) --with pyyaml --with jsonschema --with pytest --with pytest-xdist

.PHONY: check lint types test test-oldest

check: lint types test test-oldest  ## Everything CI runs

lint:  ## Mistakes and formatting
	$(UV) --with ruff ruff check .
	$(UV) --with ruff ruff format --check .

types: | $(QTOP)  ## The modules, without their tests
	PYTHONPATH=$(abspath $(QTOP)) $(UV) --python 3.12 --with mypy mypy --ignore-missing-imports $(filter-out test_%,$(wildcard *.py))

test: | $(QTOP)  ## Python 3.14 and the newest qtop, 0.9.20261227
	PYTHONPATH=$(abspath $(QTOP)) $(PYTEST) --python 3.14 python -m pytest -q -rs -n auto

test-oldest: | $(OLDEST)  ## Python 3.8 and the oldest qtop supported, 0.9.20261222
	PYTHONPATH=$(abspath $(OLDEST)) $(PYTEST) --python 3.8 python -m pytest -q -rs -n auto

.qtop/%:
	mkdir -p $@.part
	curl -sSfL --retry 3 https://github.com/qtop/qtop/archive/$*.tar.gz | tar -xz --strip-components 1 -C $@.part
	mv $@.part $@
