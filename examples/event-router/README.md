# Event router

A multi-tenant event bus where each tenant's services publish domain events (`order.placed`, `payment.failed`, `user.created`) and subscribers receive only their own tenant's stream through pattern subscriptions.

This example uses `redis-py` directly over the RESP3 port on `6379`, without a custom client library, showing standard Redis client compatibility with Ember.

## How it works

Producers publish to channels named `events:{acme}:order.placed` (covering three tenants: `acme`, `globex`, and `initech`). The `{acme}` hash tag follows standard naming conventions; Ember routes pub/sub messages by the full channel name.

Subscribers run `PSUBSCRIBE events:{acme}:*` and receive only `acme` events even while other tenants publish concurrently. When a consumer starts late, it reads the most recent event per channel from a string key (`last:events:{tenant}:...`) written by the producer with a 5-minute TTL.

`PUBSUB CHANNELS` and `PUBSUB NUMSUB` report active channels and subscriber counts at any point.

## Running the example

Start the producer and two tenant consumers in separate terminals:

```sh
# terminal 1: publish events for all three tenants
cd examples/event-router
pip install -r requirements.txt
python producer.py

# terminal 2: consume only acme events
python consumer.py acme

# terminal 3: consume only globex events
python consumer.py globex
```

## Expected behavior

Each consumer prints only events for its assigned tenant while the producer publishes across all three. Pointing `consumer.py` and `producer.py` at a standard Redis server produces the same output.

While the producer is running, you can inspect active channels with `redis-cli`:

```sh
redis-cli -p 6379 PUBSUB CHANNELS 'events:*'
redis-cli -p 6379 PUBSUB NUMSUB events:{acme}:order.placed
```
