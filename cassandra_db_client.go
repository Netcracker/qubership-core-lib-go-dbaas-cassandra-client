package cassandradbaas

import (
	"context"
	"crypto/tls"
	"errors"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	dbaasbase "github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3"
	"github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3/cache"
	"github.com/netcracker/qubership-core-lib-go-dbaas-cassandra-client/v4/model"
	"github.com/netcracker/qubership-core-lib-go/v3/utils"
)

const (
	checkConnectionQuery = "select release_version from system.local"
)

// v1 rejected anything outside this list. v2 sends the password when the list is empty.
var v1AllowedAuthenticators = []string{
	"org.apache.cassandra.auth.PasswordAuthenticator",
	"com.instaclustr.cassandra.auth.SharedSecretAuthenticator",
	"com.datastax.bdp.cassandra.auth.DseAuthenticator",
	"io.aiven.cassandra.auth.AivenAuthenticator",
	"com.ericsson.bss.cassandra.ecaudit.auth.AuditPasswordAuthenticator",
	"com.amazon.helenus.auth.HelenusAuthenticator",
	"com.ericsson.bss.cassandra.ecaudit.auth.AuditAuthenticator",
	"com.scylladb.auth.SaslauthdAuthenticator",
	"com.scylladb.auth.TransitionalAuthenticator",
	"com.instaclustr.cassandra.auth.InstaclustrPasswordAuthenticator",
}

type CassandraDbClient interface {
	GetSession(ctx context.Context) (*gocql.Session, error)
}

type cassandraDbClient struct {
	clusterConfig     *gocql.ClusterConfig
	dbaasClient       dbaasbase.DbaaSClient
	cassandraCache    *cache.DbaaSCache
	params            model.DbParams
	tlsConfigProvider func() *tls.Config
}

func (c *cassandraDbClient) getTlsConfig() *tls.Config {
	if c.tlsConfigProvider != nil {
		return c.tlsConfigProvider()
	}
	return utils.GetTlsConfig()
}

func (c *cassandraDbClient) GetSession(ctx context.Context) (*gocql.Session, error) {
	classifier := c.params.Classifier(ctx)
	key := cache.NewKey(DbType, classifier)
	sessionRaw, err := c.cassandraCache.Cache(key, c.createNewSession(ctx, classifier))
	if err != nil {
		return nil, err
	}
	session := sessionRaw.(*gocql.Session)
	if validationErr := c.isPasswordValid(ctx, session); validationErr != nil {
		logger.Warnf("Password validation failed: %v", validationErr)
		session.Close()
		c.cassandraCache.Delete(key)
		sessionRaw, err = c.cassandraCache.Cache(key, c.createNewSession(ctx, classifier))
		if err != nil {
			return nil, err
		}
		session = sessionRaw.(*gocql.Session)
		if err = waitForSessionReconnect(ctx, session, c.clusterConfig.ConnectTimeout); err != nil {
			return nil, err
		}
	}
	return session, nil
}

func waitForSessionReconnect(ctx context.Context, session *gocql.Session, waitTime time.Duration) (err error) {
	ctx, cancelContext := context.WithTimeout(ctx, waitTime)
	checkInterval := 100 * time.Millisecond
	defer cancelContext()
	err = session.Query(checkConnectionQuery).WithContext(ctx).Exec()
	for err != nil {
		select {
		case <-ctx.Done():
			return err
		case <-time.After(checkInterval):
			err = session.Query(checkConnectionQuery).WithContext(ctx).Exec()
		}
	}
	return err
}

func (c *cassandraDbClient) createNewSession(ctx context.Context, classifier map[string]interface{}) func() (interface{}, error) {
	return func() (interface{}, error) {
		logger.Debug("Create gocql session with classifier %+v", classifier)
		logicalDb, err := c.dbaasClient.GetOrCreateDb(ctx, DbType, classifier, c.params.BaseDbParams)
		if err != nil {
			return nil, err
		}
		keyspace := logicalDb.ConnectionProperties["keyspace"].(string)
		contactPointsSlice := logicalDb.ConnectionProperties["contactPoints"].([]interface{})
		port := int(logicalDb.ConnectionProperties["port"].(float64))
		username := logicalDb.ConnectionProperties["username"].(string)
		password := logicalDb.ConnectionProperties["password"].(string)
		contactPoints := make([]string, len(contactPointsSlice))
		for i, contactPoint := range contactPointsSlice {
			contactPoints[i] = contactPoint.(string)
		}
		if tls, ok := logicalDb.ConnectionProperties["tls"].(bool); ok && tls {
			logger.Infof("Connection to cassandra db with classifier %+v will be secured", classifier)

			tlsConfig := c.getTlsConfig()
			if len(contactPoints) > 0 {
				// gocql re-dials nodes discovered via system.peers by their IP and, when ServerName is
				// empty, puts that IP into it. The cassandra cert has DNS SANs only, so pin ServerName
				// to the contact point.
				tlsConfig.ServerName = contactPoints[0]
			}
			c.clusterConfig.SslOpts = &gocql.SslOptions{Config: tlsConfig}
		}

		c.clusterConfig.Hosts = contactPoints
		c.clusterConfig.Port = port
		c.clusterConfig.Keyspace = keyspace
		c.clusterConfig.Authenticator = &gocql.PasswordAuthenticator{
			Username:              username,
			Password:              password,
			AllowedAuthenticators: slices.Clone(v1AllowedAuthenticators),
		}
		logger.Debug("Build gocql session for cassandra database with classifier %+v. Contact points: %s.", classifier, contactPoints)
		session, err := c.clusterConfig.CreateSession()
		if err != nil {
			logger.ErrorC(ctx, "Unable to create gocql session: %+v", err)
			return nil, err
		}
		return session, nil
	}
}

func (c *cassandraDbClient) getNewPassword(ctx context.Context, classifier map[string]interface{}) (string, error) {
	newConnection, err := c.dbaasClient.GetConnection(ctx, DbType, classifier, c.params.BaseDbParams)
	if err != nil {
		logger.ErrorC(ctx, "Can't update connection with dbaas")
		return "", err
	}
	if newPassword, ok := newConnection["password"]; ok {
		return newPassword.(string), nil
	}
	return "", errors.New("connection string doesn't contain password field")
}

func (c *cassandraDbClient) isPasswordValid(ctx context.Context, session *gocql.Session) error {
	return session.Query(checkConnectionQuery).WithContext(ctx).Exec()
}
