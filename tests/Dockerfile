FROM python:3.12-slim
WORKDIR /w
RUN pip install --no-cache-dir httpx==0.27.0 pytest==8.0.0
COPY test_pipeline.py /w/test_pipeline.py
ENV PYTHONUNBUFFERED=1
CMD ["pytest", "-v", "/w/test_pipeline.py"]
