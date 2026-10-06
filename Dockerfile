# mdif control plane: the Streamlit app plus the framework release it deploys (wheel, notebooks, demo).
# Build:  docker build -t mdif-app .        Run:  docker run -p 8501:8501 mdif-app
# Render builds this file from render.yaml; PORT is provided by Render.

FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir build==1.2.2 && python -m build --wheel

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    MDIF_RELEASE_DIR=/app/release PORT=8501
WORKDIR /app
COPY --from=build /src/dist/ /app/release/dist/
COPY app/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir /app/release/dist/*.whl -r /tmp/requirements.txt
COPY notebooks /app/release/notebooks
COPY demo /app/release/demo
COPY app /app/app
RUN useradd --create-home --uid 10001 mdif && chown -R mdif /app
USER mdif
# Streamlit reads .streamlit/config.toml from the working directory, so run from the app folder.
WORKDIR /app/app
EXPOSE 8501
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s CMD python -c "import urllib.request,os; urllib.request.urlopen(f'http://127.0.0.1:{os.environ.get(\"PORT\",\"8501\")}/_stcore/health')"
CMD ["sh", "-c", "exec streamlit run main.py --server.port ${PORT} --server.address 0.0.0.0"]
