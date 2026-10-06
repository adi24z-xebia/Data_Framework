.PHONY: test lint wheel validate deploy-dev bootstrap-dev app app-bundle docker clean

test:
	python -m pytest -q

lint:
	ruff check src tests

wheel:
	python -m build --wheel

validate:
	PYTHONPATH=src python -m mdif.cli validate demo/project.yaml

deploy-dev: wheel
	databricks bundle deploy -t dev

bootstrap-dev: deploy-dev
	databricks bundle run -t dev mdif_bootstrap

app: wheel
	cd app && streamlit run main.py

app-bundle: wheel
	rm -rf app/release && mkdir -p app/release/dist
	cp dist/mdif-*.whl app/release/dist/ && cp -r notebooks demo app/release/
	cp app/requirements.txt app/release/requirements.base.txt
	(cat app/release/requirements.base.txt; ls app/release/dist/*.whl | sed 's|^app/|./|') > app/requirements.databricks.txt

docker:
	docker build -t mdif-app .

clean:
	rm -rf dist build .pytest_cache src/*.egg-info app/release
