# One image for both the controller API and the Streamlit dashboard; docker-compose.yml picks the command.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

COPY requirements.txt .
# Same scikit-learn that trained models/random_forest_v1.joblib, so the model unpickles cleanly
RUN pip install -r requirements.txt scikit-learn==1.8.0

COPY app ./app
COPY config ./config
COPY dashboard ./dashboard
COPY docs ./docs
COPY models ./models
COPY scripts ./scripts
# the dashboard's real-time stream tab replays this Backblaze trace
COPY data/backblaze_realtime_sample.csv ./data/
COPY .streamlit ./.streamlit

RUN useradd --create-home shs && mkdir -p /app/data && chown shs /app/data
USER shs

EXPOSE 8000 8501
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
