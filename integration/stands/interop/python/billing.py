"""Billing service: consumes order.placed, publishes invoice.created.

RabbitMQ's AMQP 1.0 client for Python. Nothing here comes from broker-kit: the queue topology and
the message format (the CloudEvents AMQP binding, binary mode) are the documented ones; the names
come from the AsyncAPI document the broker-kit service generates.
"""

import json
import os
import uuid

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://broker_kit:broker_kit@localhost:5672/")
OUT = os.environ.get("OUT", "/out/billing.jsonl")
ASYNCAPI = os.environ.get("ASYNCAPI", "/contract/rabbitmq.json")

# region amqp10-names
import json
from datetime import datetime, timezone

from rabbitmq_amqp_python_client import (
    AMQPMessagingHandler,
    Environment,
    Event,
    ExchangeSpecification,
    ExchangeToQueueBindingSpecification,
    ExchangeType,
    Message,
    QuorumQueueSpecification,
)

SOURCE = "billing"
GROUP = "billing"

# The AsyncAPI document the broker-kit service writes with generateAsyncApi({ driver }). A channel's
# address is the AMQP 1.0 address of its exchange; a receive operation names its group's queue.
with open(ASYNCAPI) as f:
    asyncapi = json.load(f)


def exchange_of(topic: str) -> str:
    return asyncapi["channels"][topic]["bindings"]["amqp"]["exchange"]["name"]


def exchange_address(topic: str) -> str:
    return asyncapi["channels"][topic]["address"]


def queue_of(topic: str, group: str) -> dict:
    return asyncapi["operations"][f"{topic}.{group}.receive"]["x-amqp-queue"]
# endregion


# region amqp10-cloudevent
def cloudevent(event_type: str, payload: dict, source: str, subject: str | None = None) -> Message:
    # The CloudEvents AMQP binding, binary mode: the attributes are application properties named
    # cloudEvents_<attribute>, datacontenttype is the content-type property, the body is a data
    # section with the JSON bytes.
    attributes = {
        "cloudEvents_specversion": "1.0",
        "cloudEvents_id": str(uuid.uuid4()),
        "cloudEvents_source": source,
        "cloudEvents_type": event_type,
        "cloudEvents_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    if subject is not None:
        attributes["cloudEvents_subject"] = subject
    return Message(
        body=json.dumps(payload).encode("utf-8"),
        inferred=True,  # bytes go out as a data section
        id=attributes["cloudEvents_id"],
        content_type="application/json",
        durable=True,
        application_properties=attributes,
    )
# endregion


def record(direction: str, message: Message):
    """What the stand checks: every message this service received or sent, as it was on the wire."""
    with open(OUT, "a") as out:
        out.write(json.dumps({
            "direction": direction,
            "headers": dict(message.application_properties or {}),
            "content_type": message.content_type,
            "message_id": message.id,
            "body": bytes(message.body).decode(),
        }) + "\n")


def main():
    environment = Environment(uri=RABBITMQ_URL)
    connection = environment.connection()
    connection.dial()

    # region amqp10-topology
    # Topology, as broker-kit declares it: a durable fanout exchange per topic and a durable
    # quorum queue per group, bound to it. The client has no setting for x-delivery-limit and
    # x-consumer-timeout, so this queue keeps RabbitMQ's defaults for both.
    management = connection.management()
    for topic in ("order.placed", "invoice.created"):
        management.declare_exchange(
            ExchangeSpecification(name=exchange_of(topic), exchange_type=ExchangeType.fanout)
        )
    queue = queue_of("order.placed", GROUP)
    management.declare_queue(QuorumQueueSpecification(name=queue["name"]))
    management.bind(
        ExchangeToQueueBindingSpecification(
            source_exchange=exchange_of("order.placed"), destination_queue=queue["name"]
        )
    )
    management.close()
    # The accepted outcome is the broker's confirm; publish raises on rejected or released.
    publisher = environment.connection()
    publisher.dial()
    invoices = publisher.publisher(exchange_address("invoice.created"))
    # endregion

    # region amqp10-handler
    class OnOrder(AMQPMessagingHandler):
        def on_amqp_message(self, event: Event):
            message = event.message
            attributes = dict(message.application_properties or {})
            if attributes.get("cloudEvents_specversion") != "1.0" or attributes.get("cloudEvents_type") != "order.placed":
                print(f"dropping a message that is not an order.placed CloudEvent: {attributes}")
                self.delivery_context.discard(event)
                return
            order = json.loads(bytes(message.body))
            print(f"order {order['orderId']} from {attributes['cloudEvents_source']} (id {message.id})")

            reply = cloudevent(
                "invoice.created",
                {"orderId": order["orderId"], "amount": 4200, "currency": "EUR"},
                source=SOURCE,
                subject=attributes.get("cloudEvents_subject"),
            )
            # Keep the trace going: the reply carries the trace context of the order.
            if "traceparent" in attributes:
                reply.application_properties["traceparent"] = attributes["traceparent"]
            # Publish first, accept after: a crash in between gives a duplicate, never a loss.
            invoices.publish(reply)
            print(f"invoice.created sent for {order['orderId']} (id {reply.id})")
            self.delivery_context.accept(event)
    # endregion

    # The stand records both directions without touching the handler above.
    handle = OnOrder.on_amqp_message
    publish = invoices.publish

    def on_amqp_message(self, event: Event):
        record("received", event.message)
        handle(self, event)

    def recording_publish(message: Message):
        record("sent", message)
        return publish(message)

    OnOrder.on_amqp_message = on_amqp_message
    invoices.publish = recording_publish

    # region amqp10-consume
    consumer = connection.consumer(queue["address"], message_handler=OnOrder(), credit=10)
    print(f"billing is waiting for orders on {queue['name']}")
    consumer.run()
    # endregion


if __name__ == "__main__":
    main()
