.PHONY: install run test test-parquet clean

install:
	python -m pip install --upgrade pip
	pip install -r requirements.txt

run:
	PYTHONPATH=src python -m lakehouse.pipeline

test:
	PYTHONPATH=src pytest -v

test-parquet:
	TABLE_FORMAT=parquet PYTHONPATH=src pytest -v

clean:
	rm -rf data spark-warehouse metastore_db derby.log .pytest_cache
