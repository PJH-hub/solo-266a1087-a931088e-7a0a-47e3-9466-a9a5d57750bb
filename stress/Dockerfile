FROM python:3.12-alpine

# docker-cli lets the client stop the old queue container once the cutover is
# reported complete (the compose file mounts /var/run/docker.sock).
RUN apk add --no-cache docker-cli

WORKDIR /app
COPY stress.py .

CMD ["python", "-u", "stress.py"]
