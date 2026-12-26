FROM python:3.12-alpine
LABEL org.opencontainers.image.source="https://github.com/dbowles1975/sessionarr"
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PORT=8080 DB_PATH=/data/connections.db
WORKDIR /app
COPY app.py /app/app.py
COPY static/sessionarr.svg /app/static/sessionarr.svg
RUN adduser -D -u 10001 app && mkdir -p /data && chown app:app /data
USER app
EXPOSE 8080
CMD ["python", "/app/app.py"]
