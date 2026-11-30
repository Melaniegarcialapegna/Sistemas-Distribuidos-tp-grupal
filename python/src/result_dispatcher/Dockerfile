FROM python:3.12-alpine

RUN pip3 install pika

COPY common ./common
COPY result_dispatcher .

ENTRYPOINT ["python3", "main.py"]