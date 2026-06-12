.PHONY: run test sample-output lint clean

run:
	python src/main_pipeline.py --seed 42

test:
	pytest tests/ -v

sample-output:
	mkdir -p sample_output
	python src/main_pipeline.py --seed 42 --output-sample-only

lint:
	ruff check src/ tests/

clean:
	rm -rf output/ tmp/ mlruns/ .pytest_cache/ __pycache__/
	find . -type d -name "__pycache__" -exec rm -rf {} +