# How to use the MongoDB plugin

Connect to any MongoDB deployment — local, Atlas, or replica set — to query and write data, and to trigger flows by polling a collection.

## Authentication

Set the `uri` property to a MongoDB connection string (e.g., `mongodb://user:password@host:27017/dbname`). For Atlas, use the `mongodb+srv://` scheme. Store the full URI in a [secret](https://kestra.io/docs/concepts/secret) to avoid exposing credentials. The host, credentials and driver options all go in `uri`: there are no separate properties for them. If the username and password are stored in separate secrets, build the URI from them, e.g. `mongodb://{{ secret('MONGO_USER') }}:{{ secret('MONGO_PASSWORD') }}@host:27017`, and [percent-encode](https://www.mongodb.com/docs/manual/reference/connection-string-formats/) reserved characters such as `@`, `:` or `/` in the stored values.

For a server whose TLS certificate comes from a private CA, set `caCertificate` to the PEM certificate of that CA. Add `clientCertificate` and `clientKey` when the server requires a client certificate. Store `clientKey` in a [secret](https://kestra.io/docs/concepts/secret), as an unencrypted PKCS #8 key. To log in with that certificate (X.509 authentication), also add `authMechanism=MONGODB-X509` to `uri`. The MongoDB Java driver ignores the `tlsCAFile` and `tlsCertificateKeyFile` URI options, so use these properties instead. A `tlsCertificateKeyFile` file holds the certificate and the key together: put each in its own property.

For replica-set deployments, the MongoDB driver sets no socket timeout by default (`socketTimeoutMS=0`), so an in-flight write or read against an unreachable primary waits on the socket instead of moving to the newly elected primary during a network partition. Add `socketTimeoutMS` to the connection URI so that a blocked operation fails and the driver can retry it once on the new primary. The driver does not retry `updateMany` and `deleteMany`. The timeout also applies to long-running reads and aggregations, so set it above your longest expected operation. For example:

```text
mongodb://m1:27017,m2:27017,m3:27017/?replicaSet=rs0&socketTimeoutMS=15000
```

## Common properties

Set `database` and `collection` on each task.

## Tasks

`Find` retrieves documents matching a filter and returns them in the `rows` output; for large results, set `store: true` to write them to Kestra internal storage and get their `uri` instead. `Aggregate` runs a pipeline and is the right choice for grouped, transformed, or multi-stage queries. A pipeline that ends with `$out` or `$merge` writes its results to the target collection on the server and returns no rows (`size` is 0); use `Find` on the target collection to read them. `InsertOne` adds a single document; `Bulk` reads write operations (inserts, updates, replaces, deletes) from an internal storage file and sends them in batches of `chunk` operations (1000 by default) — use it when writing multiple documents to avoid per-document round trips. `Update` modifies or replaces a document and `Delete` removes one; both act on the first match by default, so set `operation` to `UPDATE_MANY` or `DELETE_MANY` to apply them to every match. `Load` writes records from a Kestra internal storage file into a collection — use it after a download or transform step to ingest structured data.

`Trigger` polls a collection with a find query every `interval` (60 seconds by default) and starts an execution for each poll that returns documents, including documents an earlier poll already returned. To process new data once, set `watermarkField` to a field whose value only increases when a document is added or updated, such as `updatedAt` or `_id`.
