# TLS test fixtures

The TLS tests load these PEM files from the classpath through `TlsTestMaterial`. They are for tests only.

| File | Purpose |
| --- | --- |
| `ca.pem` | Self-signed test CA, which clients and servers trust |
| `server-cert.pem` | Server certificate for `localhost` and `127.0.0.1`, signed by the CA |
| `server-key.pem` | Key of the server, in unencrypted PKCS8 |
| `client-cert.pem` | Client certificate, signed by the CA |
| `client-key.pem` | Key of the client, in unencrypted PKCS8 |

The certificates are valid for a hundred years. To change one, generate the whole set again from the repository root, and then run the TLS tests:

```sh
just test-certs
```

The command runs `regen.sh`, which needs Bash and OpenSSL. It creates a new CA, new keys, and both certificates, and keeps no key for the CA.

For what the receiver does with a client certificate, see [TLS and client authentication](../../../../../../../../../docs/transport.md#tls-and-client-authentication).
