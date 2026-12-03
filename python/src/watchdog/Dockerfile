FROM python:3.12-alpine

RUN apk update
RUN apk add docker
RUN pip3 install pika

COPY common ./common
COPY watchdog .

ENTRYPOINT ["python3", "main.py"]
