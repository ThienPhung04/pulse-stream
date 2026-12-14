FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY pulse_stream ./pulse_stream
RUN pip install --no-cache-dir .
ENTRYPOINT ["python", "-m", "pulse_stream"]
