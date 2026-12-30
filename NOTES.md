# Notes

Team: Zulpykhar Madiyar, Dinmukhammed Abdiyev

**How to run my image:**

```bash
export IMAGE=ghcr.io/madi-droid/cdc-lab2:$(git rev-parse HEAD)
docker pull $IMAGE
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
docker compose down
```

The nodes listen on ports 8001, 8002 and 8003.

**One design decision and why:**

Every node has one queue and one background thread per peer. Chat messages, writes, money and snapshot markers all go
through the same queue. The thread sends the first items of the queue and removes them only after the peer answered 200,
so nothing is lost while the network is cut. Every item has a number, and the receiver skips numbers it already has, so a
repeated request does not create duplicates. The queue also keeps the order. The snapshot needs this: a marker must not
overtake money that was sent before it, otherwise the total is not 3000. The downside is that one slow request delays
everything behind it for that peer.

**One bug I had, how I found it, and a link to the commit that fixed it:**

All tests passed, but `curl -X POST localhost:8001/say -d '{}'` returned `Empty reply from server`. The missing
`text` raised a `KeyError` in the handler, so the connection was closed without an answer. Broken JSON, `/transfer` and
`PUT /kv` had the same problem. Now the node answers 400:
https://github.com/madi-droid/cdc-lab2/commit/197eefa5e51372e5a2e49f4aa29acbb4afcd3cf5
