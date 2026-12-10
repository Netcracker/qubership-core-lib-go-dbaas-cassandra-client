# Changelog

## v4

Module path is `github.com/netcracker/qubership-core-lib-go-dbaas-cassandra-client/v4`.
The major version was incremented because driver `github.com/apache/cassandra-gocql-driver/v2` is incompatible with code base written against `github.com/gocql/gocql` v1.

### Breaking

- Import this library as `/v4`. A require of `/v3` does not see this release.
- Cassandra driver is `github.com/apache/cassandra-gocql-driver/v2` v2.2.0. The package name stays `gocql`. Import it from that module, not from `github.com/gocql/gocql`. The driver's own list of breaking changes is [Upgrading from v1.x to v2.x](https://github.com/apache/cassandra-gocql-driver/blob/v2.2.0/UPGRADE_GUIDE.md).
- `Database.GetCassandraClient` takes `...*gocql.ClusterConfig` from driver v2.
- `CassandraDbClient.GetSession` returns `*gocql.Session` from driver v2.

`NewClient`, `ServiceDatabase`, `TenantDatabase`, `GetCassandraClient` and `GetSession` keep the same names and the same roles.

### Runtime

- Password authentication keeps the driver v1 authenticator allowlist. Driver v2 would send the DBaaS password to any server authenticator when `AllowedAuthenticators` is empty.
