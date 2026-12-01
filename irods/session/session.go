package session

import (
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/cyverse/go-irodsclient/irods/connection"
	"github.com/cyverse/go-irodsclient/irods/metrics"
	"github.com/cyverse/go-irodsclient/irods/types"
	"github.com/rs/xid"
	log "github.com/sirupsen/logrus"
)

// TransactionFailureHandler is an handler that is called when transaction operation fails
type TransactionFailureHandler func(commitFail bool, poormansRollbackFail bool)

// IRODSSession manages connections to iRODS
type IRODSSession struct {
	id             string
	account        *types.IRODSAccount
	config         *IRODSSessionConfig
	connectionPool *ConnectionPool
	logger         *log.Entry

	sharedConnections         map[*connection.IRODSConnection]int
	startNewTransaction       bool
	commitFail                bool
	poormansRollbackFail      bool
	transactionFailureHandler TransactionFailureHandler

	lastConnectionError     error
	lastConnectionErrorTime time.Time

	supportParallelUpload    bool
	supportParallelUploadSet bool

	metrics metrics.IRODSMetrics
	mutex   sync.Mutex

	connectionConnector func(*connection.IRODSConnection) error
}

// NewIRODSSession create a IRODSSession
func NewIRODSSession(account *types.IRODSAccount, config *IRODSSessionConfig) (*IRODSSession, error) {
	if account == nil {
		newErr := types.NewConnectionConfigError(nil)
		return nil, errors.Wrapf(newErr, "account is not set")
	}

	// use default config if not set
	if config == nil {
		config = &IRODSSessionConfig{}
	}

	account.FixAuthConfiguration()
	err := account.Validate()
	if err != nil {
		return nil, err
	}

	config.fillDefaults()
	err = config.Validate()
	if err != nil {
		return nil, err
	}

	sessionID := xid.New().String()

	sess := IRODSSession{
		id:                sessionID,
		account:           account,
		config:            config,
		sharedConnections: map[*connection.IRODSConnection]int{},

		// transaction
		startNewTransaction:       config.StartNewTransaction,
		commitFail:                false,
		poormansRollbackFail:      false,
		transactionFailureHandler: nil,

		lastConnectionError:     nil,
		lastConnectionErrorTime: time.Time{},

		supportParallelUpload:    false,
		supportParallelUploadSet: false,

		metrics: metrics.IRODSMetrics{},

		mutex:               sync.Mutex{},
		connectionConnector: func(conn *connection.IRODSConnection) error { return conn.Connect() },
	}

	// set logger
	if config != nil && config.LogEntry != nil {
		logFields := log.Fields{
			"session_id": sessionID,
		}

		sess.logger = config.LogEntry.WithFields(logFields)
	} else {
		// create new logger object
		var logger *log.Logger
		if config != nil && config.Logger != nil {
			logger = config.Logger
		} else {
			logger = log.StandardLogger()
		}

		logFields := log.Fields{
			"session_id":          sessionID,
			"session_host":        account.Host,
			"session_client_zone": account.ClientZone,
			"session_client_user": account.ClientUser,
		}

		if account.ClientZone != account.ProxyZone {
			logFields["session_proxy_zone"] = account.ProxyZone
		}
		if account.ClientUser != account.ProxyUser {
			logFields["session_proxy_user"] = account.ProxyUser
		}

		sess.logger = logger.WithFields(logFields)
	}

	// resolve host address
	poolAccount := *account
	if config.AddressResolver != nil {
		poolAccount.Host = config.AddressResolver(poolAccount.Host)
	}

	poolConfig := config.ToConnectionPoolConfig()
	poolConfig.Metrics = &sess.metrics
	poolConfig.LogEntry = sess.logger

	pool, err := NewConnectionPool(&poolAccount, poolConfig)
	if err != nil {
		sess.lastConnectionError = err
		sess.lastConnectionErrorTime = time.Now()

		return nil, errors.Wrapf(err, "failed to create connection pool")
	}
	sess.connectionPool = pool

	// set transaction config
	// when the user is anonymous, we cannot use transaction since we don't have access to home dir
	if sess.account.IsAnonymousUser() {
		sess.commitFail = true
		sess.poormansRollbackFail = true
	}

	return &sess, nil
}

// GetConfig returns a configuration
func (sess *IRODSSession) GetConfig() *IRODSSessionConfig {
	return sess.config
}

// GetAccount returns an account
func (sess *IRODSSession) GetAccount() *types.IRODSAccount {
	return sess.account
}

// GetLogger returns a logger
func (sess *IRODSSession) GetLogger() *log.Entry {
	return sess.logger
}

// IsConnectionError returns if there is a failure
func (sess *IRODSSession) GetLastConnectionError() (time.Time, error) {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.lastConnectionErrorTime, sess.lastConnectionError
}

func (sess *IRODSSession) getPendingError() error {
	if sess.lastConnectionError == nil {
		return nil
	}

	if types.IsPermanantFailure(sess.lastConnectionError) {
		return sess.lastConnectionError
	}

	// transitive error
	// check timeout
	if sess.lastConnectionErrorTime.Add(sess.config.ConnectionCreationTimeout).Before(time.Now()) {
		// passed timeout
		return nil
	}

	return sess.lastConnectionError
}

// AddConnectionUsageCallback adds connection usage callback
func (sess *IRODSSession) AddConnectionUsageCallback(callback ConnectionUsageCallback) string {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.connectionPool.AddUsageCallback(callback)
}

// RemoveConnectionUsageCallback removes connection usage callback
func (sess *IRODSSession) RemoveConnectionUsageCallback(id string) {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	sess.connectionPool.RemoveUsageCallback(id)
}

// IsPermanantFailure returns if there is a failure that is unfixable, permanent
func (sess *IRODSSession) IsPermanantFailure() bool {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return types.IsPermanantFailure(sess.lastConnectionError)
}

// SetTransactionFailureHandler sets transaction failure handler
func (sess *IRODSSession) SetTransactionFailureHandler(handler TransactionFailureHandler) {
	sess.transactionFailureHandler = handler
}

// SetCommitFail sets commit fail
func (sess *IRODSSession) SetCommitFail(commitFail bool) {
	sess.commitFail = commitFail
}

// SetPoormansRollbackFail sets poormans rollback fail
func (sess *IRODSSession) SetPoormansRollbackFail(poormansRollbackFail bool) {
	sess.poormansRollbackFail = poormansRollbackFail
}

// endTransaction ends transaction
func (sess *IRODSSession) endTransaction(conn *connection.IRODSConnection) error {
	// Each irods connection automatically starts a database transaction at initial setup.
	// All queries against irods using a connection will give results corresponding to the time
	// the connection was made, or since the last change using the very same connection.
	// I.e. if connections 1 and 2 are created at the same time, and connection 1 does an update,
	// connection 2 will not see it until any other change is made using connection 2.
	// The connection we get here from the connection pool might be old, and we might miss
	// changes that happened in parallel connections. We fix this by doing a rollback operation,
	// which will do nothing to the database (there are no operations staged for commit/rollback),
	// but which will close the current transaction and starts a new one - refreshing the view for
	// future queries.

	if !sess.startNewTransaction {
		// done
		return nil
	}

	if !sess.commitFail {
		commitErr := conn.Commit()
		if commitErr == nil {
			return nil
		}

		// failed to commit
		sess.commitFail = true
		sess.logger.WithError(commitErr).Debug("failed to commit transaction")

		if sess.transactionFailureHandler != nil {
			sess.transactionFailureHandler(sess.commitFail, sess.poormansRollbackFail)
		}
	}

	if !sess.poormansRollbackFail {
		// try rollback
		rollbackErr := conn.PoorMansRollback()
		if rollbackErr == nil {
			return nil
		}

		// failed to rollback
		sess.poormansRollbackFail = true
		sess.logger.WithError(rollbackErr).Debug("failed to rollback (poorman) transaction")

		if sess.transactionFailureHandler != nil {
			sess.transactionFailureHandler(sess.commitFail, sess.poormansRollbackFail)
		}
	}

	return errors.Errorf("failed to commit/rollback transaction")
}

func (sess *IRODSSession) acquireConnection(new bool, allowShared bool, noConnect bool, wait bool) (*connection.IRODSConnection, error) {
	logger := sess.logger.WithFields(log.Fields{
		"new":          new,
		"allow_shared": allowShared,
		"wait":         wait,
	})

	if allowShared {
		wait = false
	}

	// try to get it from the pool
	conn, _, err := sess.connectionPool.Get(new, noConnect, wait)
	if err != nil {
		if !types.IsConnectionPoolFullError(err) {
			// fail
			sess.lastConnectionError = err
			sess.lastConnectionErrorTime = time.Now()
			return nil, err
		}

		logger.WithError(err).Debug("failed to get a connection from the pool, the pool is full")

		if !allowShared {
			return nil, errors.Wrapf(err, "failed to get a connection from the pool, the pool is full")
		}

		// fall below
	} else {
		// put to share
		if shares, ok := sess.sharedConnections[conn]; ok {
			shares++
			sess.sharedConnections[conn] = shares
		} else {
			sess.sharedConnections[conn] = 1
		}

		if !sess.supportParallelUploadSet {
			if conn.IsConnected() {
				// check parallel upload
				sess.supportParallelUpload = conn.SupportParallelUpload()
				sess.supportParallelUploadSet = true
			}
		}

		return conn, nil
	}

	// find a connection from shared connection list that has minimum share count
	logger.Debug("Share an in-use connection as it cannot create a new connection")
	minShare := 0
	var minShareConn *connection.IRODSConnection
	for sharedConn, shareCount := range sess.sharedConnections {
		if minShare == 0 || shareCount < minShare {
			minShare = shareCount
			minShareConn = sharedConn
		}

		if minShare == 1 {
			// can't be smaller
			break
		}
	}

	if minShareConn == nil {
		sess.metrics.IncreaseCounterForConnectionPoolFailures(1)
		return nil, errors.Errorf("failed to get a shared connection, too many connections created")
	}

	// update
	minShare++
	sess.sharedConnections[minShareConn] = minShare

	return minShareConn, nil
}

// AcquireConnection acquires an idle connection
func (sess *IRODSSession) AcquireConnection(allowShared bool) (*connection.IRODSConnection, error) {
	sess.mutex.Lock()

	// return last error
	pendingErr := sess.getPendingError()
	if pendingErr != nil {
		sess.mutex.Unlock()
		return nil, errors.Wrapf(pendingErr, "failed to get a connection from the pool because pending error is found")
	}

	// try to get a connection from the pool without waiting
	conn, err := sess.acquireConnection(false, allowShared, false, false)
	if err == nil {
		// got a connection from the pool, return it
		sess.mutex.Unlock()
		return conn, err
	}

	// we don't need to wait, other type of error
	if !types.IsConnectionPoolFullError(err) || !sess.config.WaitConnection || allowShared {
		sess.mutex.Unlock()
		return nil, err
	}

	// wait for a connection to be available
	// ReturnConnection will wakeup sess.mutex
	sess.mutex.Unlock()

	conn, _, err = sess.connectionPool.Get(false, false, true)
	if err != nil {
		return nil, err
	}

	// update sharedConnections
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	// put to share
	if shares, ok := sess.sharedConnections[conn]; ok {
		shares++
		sess.sharedConnections[conn] = shares
	} else {
		sess.sharedConnections[conn] = 1
	}

	if !sess.supportParallelUploadSet {
		if conn.IsConnected() {
			// check parallel upload
			sess.supportParallelUpload = conn.SupportParallelUpload()
			sess.supportParallelUploadSet = true
		}
	}

	return conn, nil
}

// AcquireNewConnection acquires a new connection
func (sess *IRODSSession) AcquireNewConnection(allowShared bool) (*connection.IRODSConnection, error) {
	sess.mutex.Lock()

	// return last error
	pendingErr := sess.getPendingError()
	if pendingErr != nil {
		sess.mutex.Unlock()
		return nil, errors.Wrapf(pendingErr, "failed to get a connection from the pool because pending error is found")
	}

	// try to get a connection from the pool without waiting
	conn, err := sess.acquireConnection(true, allowShared, false, false)
	if err == nil {
		// got a connection from the pool, return it
		sess.mutex.Unlock()
		return conn, err
	}

	// we don't need to wait, other type of error
	if !types.IsConnectionPoolFullError(err) || !sess.config.WaitConnection || allowShared {
		sess.mutex.Unlock()
		return nil, err
	}

	// wait for a connection to be available
	// ReturnConnection will wakeup sess.mutex
	sess.mutex.Unlock()

	conn, _, err = sess.connectionPool.Get(true, false, true)
	if err != nil {
		return nil, err
	}

	// update sharedConnections
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	// put to share
	if shares, ok := sess.sharedConnections[conn]; ok {
		shares++
		sess.sharedConnections[conn] = shares
	} else {
		sess.sharedConnections[conn] = 1
	}

	if !sess.supportParallelUploadSet {
		if conn.IsConnected() {
			// check parallel upload
			sess.supportParallelUpload = conn.SupportParallelUpload()
			sess.supportParallelUploadSet = true
		}
	}

	return conn, nil
}

// AcquireConnectionsMulti acquires multiple idle connections
func (sess *IRODSSession) AcquireConnectionsMulti(number int, allowShared bool) ([]*connection.IRODSConnection, error) {
	sess.mutex.Lock()

	// return last error
	pendingErr := sess.getPendingError()
	if pendingErr != nil {
		sess.mutex.Unlock()
		return nil, errors.Wrapf(pendingErr, "failed to get a connection from the pool because pending error is found")
	}

	poolFull := false
	maxConns := sess.connectionPool.GetMaxConnections()

	requestedNum := number
	if requestedNum > maxConns {
		requestedNum = maxConns
		poolFull = true
	}

	connections := []*connection.IRODSConnection{}
	for i := 0; i < requestedNum; i++ {
		// this does not return connection fully connected
		conn, err := sess.acquireConnection(false, allowShared, true, false)
		if err != nil {
			// return current connections
			if types.IsConnectionPoolFullError(err) {
				poolFull = true
				break
			}

			sess.mutex.Unlock()
			return connections, err
		}

		connections = append(connections, conn)
	}

	// Every connection is in use. Like AcquireConnection, wait for one to come back when the
	// session is configured to, so that the caller runs in one task rather than failing while
	// the others are busy. Waiting for one only, never for the whole number, cannot deadlock
	// against other callers each holding a part of the pool.
	if len(connections) == 0 && poolFull && requestedNum > 0 && sess.config.WaitConnection && !allowShared {
		// ReturnConnection needs the session mutex to give a connection back and wake the waiter
		sess.mutex.Unlock()
		conn, _, err := sess.connectionPool.Get(false, true, true)
		sess.mutex.Lock()
		if err != nil {
			sess.mutex.Unlock()
			return nil, errors.Wrapf(err, "failed to wait for a connection to be available")
		}

		if shares, ok := sess.sharedConnections[conn]; ok {
			sess.sharedConnections[conn] = shares + 1
		} else {
			sess.sharedConnections[conn] = 1
		}
		connections = append(connections, conn)
	}

	connector := sess.connectionConnector
	if connector == nil {
		connector = func(conn *connection.IRODSConnection) error { return conn.Connect() }
	}
	sess.mutex.Unlock()

	// Connect outside the session lock. Each goroutine writes only its own result slot, and the
	// caller merges results after Wait, avoiding concurrent append/error writes.
	connectErrors := make([]error, len(connections))
	wait := sync.WaitGroup{}
	for i, conn := range connections {
		if !conn.IsConnected() {
			wait.Add(1)

			go func(index int, connectionToConnect *connection.IRODSConnection) {
				defer wait.Done()

				err := connector(connectionToConnect)
				if err != nil {
					connectErrors[index] = errors.Wrapf(err, "failed to connect to iRODS server")
				}
			}(i, conn)
		}
	}

	wait.Wait()

	newConnections := make([]*connection.IRODSConnection, 0, len(connections))
	failedConnections := make([]*connection.IRODSConnection, 0)
	connectionErrors := make([]error, 0)
	for i, conn := range connections {
		if connectErrors[i] != nil {
			failedConnections = append(failedConnections, conn)
			connectionErrors = append(connectionErrors, connectErrors[i])
		} else {
			newConnections = append(newConnections, conn)
		}
	}

	// Failed reservations must be removed from the session registry before being discarded.
	if len(failedConnections) > 0 {
		sess.mutex.Lock()
		for _, conn := range failedConnections {
			if shares, ok := sess.sharedConnections[conn]; ok {
				if shares <= 1 {
					delete(sess.sharedConnections, conn)
				} else {
					sess.sharedConnections[conn] = shares - 1
				}
			}
		}
		sess.mutex.Unlock()

		for _, conn := range failedConnections {
			sess.connectionPool.Discard(conn)
		}
	}

	var fullErr error
	if poolFull {
		fullErr = types.NewConnectionPoolFullError(number, maxConns)
	}

	if fullErr != nil {
		connectionErrors = append(connectionErrors, fullErr)
	}
	if len(connectionErrors) > 0 {
		return newConnections, errors.Join(connectionErrors...)
	}

	return newConnections, nil
}

func (sess *IRODSSession) returnConnection(conn *connection.IRODSConnection) error {
	if share, ok := sess.sharedConnections[conn]; ok {
		share--
		if share <= 0 {
			// no share
			delete(sess.sharedConnections, conn)

			conn.Lock()

			if conn.IsSocketFailed() {
				conn.Unlock()

				// discard, since we cannot reuse the connection
				sess.connectionPool.Discard(conn)
				return nil
			} else if conn.IsTransactionDirty() {
				err := sess.endTransaction(conn)
				if err != nil {
					conn.Unlock()

					sess.logger.Debug(err)

					// discard, since we cannot reuse the connection
					sess.connectionPool.Discard(conn)
					return nil
				}

				// clear transaction
				conn.SetTransactionDirty(false)
			}
			conn.Unlock()

			err := sess.connectionPool.Return(conn)
			if err != nil {
				return errors.Wrapf(err, "failed to return an idle connection")
			}
		} else {
			sess.sharedConnections[conn] = share
		}
	} else {
		// unknown connection
		if conn.IsConnected() {
			_ = conn.Disconnect()
		}
	}

	return nil
}

// ReturnConnection returns an idle connection with transaction close
func (sess *IRODSSession) ReturnConnection(conn *connection.IRODSConnection) error {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.returnConnection(conn)
}

// ReturnConnectionsMulti returns multiple idle connections with transaction close
func (sess *IRODSSession) ReturnConnectionsMulti(conns []*connection.IRODSConnection) error {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	var firstErr error
	for _, conn := range conns {
		err := sess.returnConnection(conn)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	return firstErr
}

// DiscardConnection discards a connection
func (sess *IRODSSession) DiscardConnection(conn *connection.IRODSConnection) {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	if share, ok := sess.sharedConnections[conn]; ok {
		share--
		if share <= 0 {
			// no share
			delete(sess.sharedConnections, conn)

			sess.connectionPool.Discard(conn)
			return
		} else {
			sess.sharedConnections[conn] = share
		}
	} else {
		// unknown connection
		if conn.IsConnected() {
			_ = conn.Disconnect()
		}
	}
}

// Release releases all connections
func (sess *IRODSSession) Release() {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	// we don't disconnect connections here,
	// we will disconnect it when calling pool.Release
	sess.sharedConnections = map[*connection.IRODSConnection]int{}

	sess.lastConnectionError = nil

	sess.connectionPool.Release()
}

// SupportParallelUpload returns if parallel upload is supported
func (sess *IRODSSession) SupportParallelUpload() bool {
	sess.mutex.Lock()

	// return last error
	pendingErr := sess.getPendingError()
	if pendingErr != nil {
		sess.mutex.Unlock()
		return false
	}

	if !sess.supportParallelUploadSet {
		// Do not hold the session mutex while waiting for the pool. Returning a
		// connection needs the same mutex and is what wakes this wait.
		sess.mutex.Unlock()
		conn, _, err := sess.connectionPool.Get(false, false, true)
		sess.mutex.Lock()
		if err != nil {
			if !types.IsConnectionPoolFullError(err) {
				sess.lastConnectionError = err
				sess.lastConnectionErrorTime = time.Now()
			}

			sess.mutex.Unlock()
			return false
		}

		conn.Lock()

		// check parallel upload
		sess.supportParallelUpload = conn.SupportParallelUpload()
		sess.logger.Debugf("support parallel upload: %t", sess.supportParallelUpload)

		conn.Unlock()

		sess.connectionPool.Return(conn) //nolint
		sess.supportParallelUploadSet = true
	}

	supportParallelUpload := sess.supportParallelUpload
	sess.mutex.Unlock()
	return supportParallelUpload
}

// GetOpenConnections returns the number of connections open in the pool
func (sess *IRODSSession) GetOpenConnections() int {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.connectionPool.GetOpenConnections()
}

// GetMaxConnections returns the maximum number of connections in the pool
func (sess *IRODSSession) GetMaxConnections() int {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.connectionPool.GetMaxConnections()
}

// GetOccupiedConnections returns the number of occupied connections in the pool
func (sess *IRODSSession) GetOccupiedConnections() int {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.connectionPool.GetOccupiedConnections()
}

// GetIdleConnections returns total number of idle connections
func (sess *IRODSSession) GetIdleConnections() int {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.connectionPool.GetIdleConnections()
}

// GetAvailableConnections returns the number of available connections in the pool
func (sess *IRODSSession) GetAvailableConnections() int {
	sess.mutex.Lock()
	defer sess.mutex.Unlock()

	return sess.connectionPool.GetAvailableConnections()
}

// GetMetrics returns metrics
func (sess *IRODSSession) GetMetrics() *metrics.IRODSMetrics {
	return &sess.metrics
}

// GetRedirectionConnection returns redirection connection to resource server
func (sess *IRODSSession) GetRedirectionConnection(controlConnection *connection.IRODSConnection, redirectionInfo *types.IRODSRedirectionInfo) (*connection.IRODSResourceServerConnection, error) {
	// make a copy of redirectionInfo
	resourceServerInfo := *redirectionInfo
	if sess.config.AddressResolver != nil {
		resourceServerInfo.Host = sess.config.AddressResolver(resourceServerInfo.Host)
	}

	// these sockets carry the bulk of the data, so they are worth sizing deliberately
	poolSendBufferSize, poolRecvBufferSize := sess.connectionPool.GetTcpBufferSizes()

	connConfig := &connection.IRODSResourceServerConnectionConfig{
		ConnectTimeout:    sess.config.ConnectionCreationTimeout,
		TcpSendBufferSize: resolveRedirectionBufferSize(sess.config.TcpSendBufferSize, resourceServerInfo.WindowSize, poolSendBufferSize),
		TcpRecvBufferSize: resolveRedirectionBufferSize(sess.config.TcpRecvBufferSize, resourceServerInfo.WindowSize, poolRecvBufferSize),
		Metrics:           &sess.metrics,
	}

	return connection.NewIRODSResourceServerConnection(controlConnection, &resourceServerInfo, connConfig)
}

// resolveRedirectionBufferSize returns the socket buffer size for one direction of a data
// connection to a resource server. A zero size leaves that direction to the kernel.
//
// The caller's own setting wins. Failing that the server's window size is used, which the
// reference client sets on both directions of a portal socket. It is zero unless an
// administrator asked for one with msiSetNumThreads, so a zero falls through to what the pool
// resolved against the system's limits.
func resolveRedirectionBufferSize(configuredSize int, serverWindowSize int, poolSize int) int {
	if configuredSize > 0 {
		return configuredSize
	}

	if serverWindowSize > 0 {
		return serverWindowSize
	}

	return poolSize
}
