FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir flask==3.0.3 gunicorn==22.0.0
COPY app.py gunicorn.conf.py index.html ./
COPY assets ./assets

ENV PORT=8080
EXPOSE 8080
CMD ["sh", "-c", "gunicorn app:app --bind 0.0.0.0:${PORT} --config gunicorn.conf.py"]
