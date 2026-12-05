FROM python:3.13-slim
# RabbitMQ's AMQP 1.0 client needs python-qpid-proton, which has no Linux wheels: it is built here.
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev libssl-dev \
	&& pip install --no-cache-dir pika==1.3.2 rabbitmq-amqp-python-client==1.0.1 \
		nats-py==2.16.0 redis==8.1.0 'faststream[rabbit,nats,redis]==0.7.9' 'psycopg[binary]==3.3.9' \
	&& rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY *.py ./
CMD ["python", "-u", "shipping.py"]
