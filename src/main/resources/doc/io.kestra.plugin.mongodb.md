# How to use the MongoDB plugin

Connect to any MongoDB deployment — local, Atlas, or replica set — to query, write, and trigger flows from collection changes.

## Authentication

Set the `uri` property to a MongoDB connection string (e.g., `mongodb://user:password@host:27017/dbname`). For Atlas, use the `mongodb+srv://` scheme. Store the full URI in a [secret](https://kestra.io/docs/concepts/secret) to avoid exposing credentials. Alternatively, set `host`, `port`, `username`, and `password` individually if you prefer not to construct the URI manually.

For a server whose TLS certificate comes from a private CA, set `caCertificate` to the PEM certificate of that CA. Add `clientCertificate` and `clientKey` when the server requires a client certificate or for X.509 authentication. The MongoDB Java driver ignores the `tlsCAFile` and `tlsCertificateKeyFile` URI options, so use these properties instead.

## Common properties

Set `database` and `collection` on each task.

## Tasks

`Find` retrieves documents matching a filter and returns them as Kestra internal storage for downstream tasks. `Aggregate` runs a pipeline and is the right choice for grouped, transformed, or multi-stage queries. `InsertOne` adds a single document; `Bulk` handles batched write operations (inserts, updates, deletes) in a single request — use `Bulk` when writing multiple documents to avoid per-document round trips. `Update` modifies matching documents and `Delete` removes them. `Load` writes records from a Kestra internal storage file into a collection — use it after a download or transform step to ingest structured data.

`Trigger` polls a collection on a schedule and starts one execution per batch of new documents matching a filter. Use it to drive downstream processing whenever new data arrives in MongoDB.
