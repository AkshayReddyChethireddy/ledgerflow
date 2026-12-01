DATE ?= $(shell date -u +%F)
DATA ?= data
export LEDGERFLOW_DATA := $(abspath $(DATA))

.PHONY: install run generate silver dbt test backfill clean

install:
	pip install -r requirements.txt

generate:
	python -m ledgerflow.generate --date $(DATE) --out $(DATA)

silver:
	python -m ledgerflow.bronze_to_silver --data $(DATA) --date $(DATE)

dbt:
	cd dbt && dbt build --profiles-dir .

run: generate silver dbt

backfill:  ## make backfill FROM=2026-11-25 TO=2026-12-01
	@d=$(FROM); while [ "$$d" != "$$(date -u -d "$(TO) + 1 day" +%F)" ]; do \
		$(MAKE) --no-print-directory generate silver DATE=$$d || exit 1; \
		d=$$(date -u -d "$$d + 1 day" +%F); done
	$(MAKE) --no-print-directory dbt

test:
	pytest -q tests

clean:
	rm -rf $(DATA) dbt/target dbt/logs
