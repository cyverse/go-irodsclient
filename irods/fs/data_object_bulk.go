package fs

import (
	"bytes"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cyverse/go-irodsclient/irods/common"
	"github.com/cyverse/go-irodsclient/irods/connection"
	"github.com/cyverse/go-irodsclient/irods/message"
	"github.com/cyverse/go-irodsclient/irods/session"
	"github.com/cyverse/go-irodsclient/irods/types"
	"github.com/cyverse/go-irodsclient/irods/util"

	log "github.com/sirupsen/logrus"
)

// CloseDataObjectReplica closes a file handle of a data object replica, only used by parallel upload
func CloseDataObjectReplica(conn *connection.IRODSConnection, handle *types.IRODSFileHandle) error {
	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	// lock the connection
	conn.Lock()
	defer conn.Unlock()

	if !conn.SupportParallelUpload() {
		// serial upload
		return errors.Errorf("does not support close replica in current iRODS Version")
	}

	request := message.NewIRODSMessageCloseDataObjectReplicaRequest(handle.FileDescriptor, false, false, false, false, false)
	response := message.IRODSMessageCloseDataObjectReplicaResponse{}
	err := conn.RequestAndCheck(request, &response, nil, conn.GetOperationTimeout())
	if err != nil {
		if types.GetIRODSErrorCode(err) == common.CAT_NO_ROWS_FOUND || types.GetIRODSErrorCode(err) == common.CAT_UNKNOWN_FILE {
			newErr := errors.Join(err, types.NewFileNotFoundError(handle.Path))
			return errors.Wrapf(newErr, "failed to find the data object for path %q", handle.Path)
		} else if types.GetIRODSErrorCode(err) == common.CAT_UNKNOWN_COLLECTION {
			newErr := errors.Join(err, types.NewFileNotFoundError(handle.Path))
			return errors.Wrapf(newErr, "failed to find the collection for path %q", handle.Path)
		}

		return errors.Wrapf(err, "failed to close data object replica")
	}
	return nil
}

// UploadDataObjectFromBuffer put a data object to the iRODS path from buffer
func UploadDataObjectFromBuffer(sess *session.IRODSSession, buffer *bytes.Buffer, irodsPath string, resource string, replicate bool, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	fileLength := int64(buffer.Len())

	conn, err := sess.AcquireConnection(false)
	if err != nil {
		return errors.Wrapf(err, "failed to get connection")
	}

	defer func() {
		_ = sess.ReturnConnection(conn)
	}()

	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	// open a new file
	handle, err := CreateDataObject(conn, irodsPath, resource, "w+", true, keywords)
	//handle, err := OpenDataObjectWithOperation(conn, irodsPath, resource, "w+", common.OPER_TYPE_NONE, keywords)
	if err != nil {
		return errors.Wrapf(err, "failed to open data object %q", irodsPath)
	}

	totalBytesUploaded := int64(0)
	if transferCallback != nil {
		transferCallback("upload", totalBytesUploaded, fileLength)
	}

	// copy
	writeErr := WriteDataObjectWithTrackerCallBack(conn, handle, buffer.Bytes(), nil)
	if transferCallback != nil {
		transferCallback("upload", fileLength, fileLength)
	}

	closeErr := CloseDataObject(conn, handle)

	if writeErr != nil {
		return writeErr
	}

	if closeErr != nil {
		return closeErr
	}

	// replicate
	if replicate {
		replErr := ReplicateDataObject(conn, irodsPath, "", true, false)
		if replErr != nil {
			return replErr
		}
	}

	return nil
}

// UploadDataObjectFromBufferWithConnections put a data object to the iRODS path from buffer
func UploadDataObjectFromBufferWithConnection(conn *connection.IRODSConnection, buffer *bytes.Buffer, irodsPath string, resource string, replicate bool, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conn.GetAccount()
		resource = account.DefaultResource
	}

	fileLength := int64(buffer.Len())

	// open a new file
	handle, err := CreateDataObject(conn, irodsPath, resource, "w+", true, keywords)
	//handle, err := OpenDataObjectWithOperation(conn, irodsPath, resource, "w+", common.OPER_TYPE_NONE, keywords)
	if err != nil {
		return errors.Wrapf(err, "failed to open data object %q", irodsPath)
	}

	totalBytesUploaded := int64(0)
	if transferCallback != nil {
		transferCallback("upload", totalBytesUploaded, fileLength)
	}

	// copy
	writeErr := WriteDataObjectWithTrackerCallBack(conn, handle, buffer.Bytes(), nil)
	if transferCallback != nil {
		transferCallback("upload", fileLength, fileLength)
	}

	closeErr := CloseDataObject(conn, handle)

	if writeErr != nil {
		return writeErr
	}

	if closeErr != nil {
		return closeErr
	}

	// replicate
	if replicate {
		replErr := ReplicateDataObject(conn, irodsPath, "", true, false)
		if replErr != nil {
			return replErr
		}
	}

	return nil
}

// UploadDataObject put a data object at the local path to the iRODS path
func UploadDataObject(sess *session.IRODSSession, localPath string, irodsPath string, resource string, replicate bool, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := sess.GetLogger().WithFields(log.Fields{
		"local_path": localPath,
		"irods_path": irodsPath,
		"resource":   resource,
		"replicate":  replicate,
	})

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	stat, err := os.Stat(localPath)
	if err != nil {
		return errors.Wrapf(err, "failed to stat file %q", localPath)
	}

	fileLength := stat.Size()

	logger.Debug("upload data object")

	conn, err := sess.AcquireConnection(false)
	if err != nil {
		return errors.Wrapf(err, "failed to get connection")
	}

	defer func() {
		_ = sess.ReturnConnection(conn)
	}()

	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	f, err := os.OpenFile(localPath, os.O_RDONLY, 0)
	if err != nil {
		return errors.Wrapf(err, "failed to open file %q", localPath)
	}
	defer func() {
		_ = f.Close()
	}()

	// open a new file
	handle, err := CreateDataObject(conn, irodsPath, resource, "w+", true, keywords)
	//handle, err := OpenDataObjectWithOperation(conn, irodsPath, resource, "w+", common.OPER_TYPE_NONE, keywords)
	if err != nil {
		return errors.Wrapf(err, "failed to open data object %q", irodsPath)
	}

	totalBytesUploaded := int64(0)
	if transferCallback != nil {
		transferCallback("upload", totalBytesUploaded, fileLength)
	}

	// block write call-back
	blockWriteCallback := func(taskName string, processed int64, total int64) {
		if transferCallback != nil {
			transferCallback("upload", totalBytesUploaded+processed, fileLength)
		}
	}

	// copy
	// read blocks from the local file in background, so that reading the next block from disk
	// overlaps with sending the current one to the server
	blockReader := newParallelUploadReader(f, localPath, 0, -1, parallelUploadReadBufferDepth, common.ReadWriteBufferSize)
	defer func() {
		_ = blockReader.Close()
	}()

	var writeErr error
	for {
		block, readErr := blockReader.Next()
		if readErr != nil {
			writeErr = readErr
			break
		}

		if block == nil {
			// read the whole file
			break
		}

		writeErr = WriteDataObjectWithTrackerCallBack(conn, handle, block.buffer[:block.length], blockWriteCallback)
		blockReader.Release(block)
		if writeErr != nil {
			break
		}

		totalBytesUploaded += int64(block.length)
	}

	closeErr := CloseDataObject(conn, handle)

	if writeErr != nil {
		return writeErr
	}

	if closeErr != nil {
		return closeErr
	}

	// replicate
	if replicate {
		replErr := ReplicateDataObject(conn, irodsPath, "", true, false)
		if replErr != nil {
			return replErr
		}
	}

	return nil
}

// UploadDataObjectWithConnection put a data object at the local path to the iRODS path
func UploadDataObjectWithConnection(conn *connection.IRODSConnection, localPath string, irodsPath string, resource string, replicate bool, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := conn.GetLogger().WithFields(log.Fields{
		"local_path": localPath,
		"irods_path": irodsPath,
		"resource":   resource,
		"replicate":  replicate,
	})

	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conn.GetAccount()
		resource = account.DefaultResource
	}

	stat, err := os.Stat(localPath)
	if err != nil {
		return errors.Wrapf(err, "failed to stat file %q", localPath)
	}

	fileLength := stat.Size()

	logger.Debug("upload data object")

	f, err := os.OpenFile(localPath, os.O_RDONLY, 0)
	if err != nil {
		return errors.Wrapf(err, "failed to open file %q", localPath)
	}
	defer func() {
		_ = f.Close()
	}()

	// open a new file
	handle, err := CreateDataObject(conn, irodsPath, resource, "w+", true, keywords)
	//handle, err := OpenDataObjectWithOperation(conn, irodsPath, resource, "w+", common.OPER_TYPE_NONE, keywords)
	if err != nil {
		return errors.Wrapf(err, "failed to open data object %q", irodsPath)
	}

	totalBytesUploaded := int64(0)
	if transferCallback != nil {
		transferCallback("upload", totalBytesUploaded, fileLength)
	}

	// block write call-back
	blockWriteCallback := func(taskName string, processed int64, total int64) {
		if transferCallback != nil {
			transferCallback("upload", totalBytesUploaded+processed, fileLength)
		}
	}

	// copy
	// read blocks from the local file in background, so that reading the next block from disk
	// overlaps with sending the current one to the server
	blockReader := newParallelUploadReader(f, localPath, 0, -1, parallelUploadReadBufferDepth, common.ReadWriteBufferSize)
	defer func() {
		_ = blockReader.Close()
	}()

	var writeErr error
	for {
		block, readErr := blockReader.Next()
		if readErr != nil {
			writeErr = readErr
			break
		}

		if block == nil {
			// read the whole file
			break
		}

		writeErr = WriteDataObjectWithTrackerCallBack(conn, handle, block.buffer[:block.length], blockWriteCallback)
		blockReader.Release(block)
		if writeErr != nil {
			break
		}

		totalBytesUploaded += int64(block.length)
	}

	closeErr := CloseDataObject(conn, handle)

	if writeErr != nil {
		return writeErr
	}

	if closeErr != nil {
		return closeErr
	}

	// replicate
	if replicate {
		replErr := ReplicateDataObject(conn, irodsPath, "", true, false)
		if replErr != nil {
			return replErr
		}
	}

	return nil
}

// UploadDataObjectParallel put a data object at the local path to the iRODS path in parallel
// Partitions a file into n (taskNum) tasks and uploads in parallel
func UploadDataObjectParallel(sess *session.IRODSSession, localPath string, irodsPath string, resource string, taskNum int, replicate bool, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := sess.GetLogger().WithFields(log.Fields{
		"local_path": localPath,
		"irods_path": irodsPath,
		"resource":   resource,
		"task_num":   taskNum,
		"replicate":  replicate,
	})

	if !sess.SupportParallelUpload() {
		// serial upload
		return UploadDataObject(sess, localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	stat, err := os.Stat(localPath)
	if err != nil {
		return errors.Wrapf(err, "failed to stat file %q", localPath)
	}

	fileLength := stat.Size()

	if fileLength == 0 {
		// empty file
		return UploadDataObject(sess, localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	numTasks := taskNum
	if numTasks <= 0 {
		numTasks = util.GetNumTasksForParallelTransfer(fileLength)
	}
	// a small file runs in fewer tasks, each moving at least util.TransferTaskMinLength
	numTasks = len(splitParallelTransfer(fileLength, numTasks))

	if numTasks == 1 {
		// serial upload
		return UploadDataObject(sess, localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	// acquire all connections
	// 1 control connection + numTasks transfer connections
	connections, err := sess.AcquireConnectionsMulti(1+numTasks, false)
	if err != nil {
		if len(connections) == 0 {
			return errors.Wrapf(err, "failed to get %d connections, got %d", 1+numTasks, len(connections))
		}

		logger.WithError(err).Debugf("failed to get %d connections, got %d", 1+numTasks, len(connections))
	}

	// if we have only one connection, use serial upload
	if len(connections) == 1 {
		// only one is available
		err := sess.ReturnConnection(connections[0])
		if err != nil {
			return errors.Wrapf(err, "failed to return connection")
		}

		return UploadDataObject(sess, localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	controlConn := connections[0]
	transferConns := connections[1:]

	defer func() {
		_ = sess.ReturnConnection(controlConn)
	}()

	for _, conn := range connections {
		if conn == nil || !conn.IsConnected() {
			for _, conn := range transferConns {
				sess.DiscardConnection(conn)
			}

			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// adjust number of tasks
	if numTasks != len(transferConns) {
		logger.Debugf("adjust number of tasks from %d to %d", numTasks, len(transferConns))
		numTasks = len(transferConns)
	}

	// with fewer connections than asked for, the split can come out shorter
	// still, give back the connections no task uses
	partitions := splitParallelTransfer(fileLength, numTasks)
	for _, conn := range transferConns[len(partitions):] {
		_ = sess.ReturnConnection(conn)
	}
	transferConns = transferConns[:len(partitions)]
	numTasks = len(partitions)

	logger.Debugf("upload data object in parallel, size(%d), threads(%d)", fileLength, numTasks)

	// open a new file
	handle, err := OpenDataObjectForPutParallel(controlConn, irodsPath, resource, "w+", common.OPER_TYPE_NONE, numTasks, fileLength, keywords)
	if err != nil {
		for _, conn := range transferConns {
			sess.DiscardConnection(conn)
		}
		return err
	}

	replicaToken, resourceHierarchy, err := GetReplicaAccessInfo(controlConn, handle)
	if err != nil {
		for _, conn := range transferConns {
			sess.DiscardConnection(conn)
		}

		closeErr := CloseDataObject(controlConn, handle)
		if closeErr != nil {
			return closeErr
		}
		return err
	}

	logger.Debugf("replicaToken %s, resourceHierarchy %s", replicaToken, resourceHierarchy)

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	totalBytesUploaded := int64(0)
	if transferCallback != nil {
		transferCallback("upload", atomic.LoadInt64(&totalBytesUploaded), fileLength)
	}

	uploadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("uploading data object partition")

		// close transfer connection after use
		defer func() {
			sess.DiscardConnection(transferConn)
			taskWaitGroup.Done()
		}()

		// open the file with read-write mode
		// to not seek to end
		taskHandle, _, taskErr := OpenDataObjectWithReplicaToken(transferConn, irodsPath, resource, "w", replicaToken, resourceHierarchy, numTasks, fileLength, keywords)
		if taskErr != nil {
			reportParallelTransferError(errChan, taskErr)
			return
		}
		defer func() {
			errClose := CloseDataObjectReplica(transferConn, taskHandle)
			if errClose != nil {
				reportParallelTransferError(errChan, errClose)
			}
		}()

		f, taskErr := os.OpenFile(localPath, os.O_RDONLY, 0)
		if taskErr != nil {
			reportParallelTransferError(errChan, errors.Wrapf(taskErr, "failed to open file %q", localPath))
			return
		}
		defer func() {
			_ = f.Close()
		}()

		taskNewOffset, taskErr := SeekDataObject(transferConn, taskHandle, taskOffset, types.SeekSet)
		if taskErr != nil {
			reportParallelTransferError(errChan, taskErr)
			return
		}

		if taskNewOffset != taskOffset {
			reportParallelTransferError(errChan, errors.Errorf("failed to seek to target offset %d", taskOffset))
			return
		}

		// copy
		// read blocks from the local file in background, so that reading the next block from disk
		// overlaps with sending the current one to the server
		blockReader := newParallelUploadReader(f, localPath, taskOffset, taskLength, parallelUploadReadBufferDepth, common.ReadWriteBufferSize)
		defer func() {
			_ = blockReader.Close()
		}()

		var taskWriteErr error
		for {
			block, taskReadErr := blockReader.Next()
			if taskReadErr != nil {
				taskWriteErr = taskReadErr
				break
			}

			if block == nil {
				// read the whole partition
				break
			}

			taskWriteErr = WriteDataObjectWithTrackerCallBack(transferConn, taskHandle, block.buffer[:block.length], nil)
			blockReader.Release(block)
			if taskWriteErr != nil {
				break
			}

			atomic.AddInt64(&totalBytesUploaded, int64(block.length))
			if transferCallback != nil {
				transferCallback("upload", atomic.LoadInt64(&totalBytesUploaded), fileLength)
			}
		}

		if taskWriteErr != nil {
			reportParallelTransferError(errChan, taskWriteErr)
		}
	}

	for i, partition := range partitions {
		taskWaitGroup.Add(1)
		go uploadTask(i, transferConns[i], partition.offset, partition.length)
	}

	taskWaitGroup.Wait()

	if len(errChan) > 0 {
		_ = CloseDataObject(controlConn, handle)
		return <-errChan
	}

	err = CloseDataObject(controlConn, handle)
	if err != nil {
		return err
	}

	// replicate
	if replicate {
		err = ReplicateDataObject(controlConn, irodsPath, "", true, false)
		if err != nil {
			return err
		}
	}

	return nil
}

// UploadDataObjectParallelWithConnections put a data object at the local path to the iRODS path in parallel
// Partitions a file into n (taskNum) tasks and uploads in parallel
func UploadDataObjectParallelWithConnections(conns []*connection.IRODSConnection, localPath string, irodsPath string, resource string, replicate bool, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	if len(conns) == 0 {
		return errors.Errorf("no connections provided")
	}

	logger := conns[0].GetLogger().WithFields(log.Fields{
		"local_path": localPath,
		"irods_path": irodsPath,
		"resource":   resource,
		"replicate":  replicate,
	})

	for _, conn := range conns {
		if conn == nil || !conn.IsConnected() {
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	if !conns[0].SupportParallelUpload() {
		// serial upload
		return UploadDataObjectWithConnection(conns[0], localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conns[0].GetAccount()
		resource = account.DefaultResource
	}

	stat, err := os.Stat(localPath)
	if err != nil {
		return errors.Wrapf(err, "failed to stat file %q", localPath)
	}

	fileLength := stat.Size()

	if fileLength == 0 {
		// empty file
		return UploadDataObjectWithConnection(conns[0], localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	// if we have only one data connection, use serial upload
	if len(conns) < 2 {
		// serial upload
		return UploadDataObjectWithConnection(conns[0], localPath, irodsPath, resource, replicate, keywords, transferCallback)
	}

	controlConn := conns[0]
	transferConns := conns[1:]

	// a small file runs in fewer tasks than there are connections, each moving
	// at least util.TransferTaskMinLength
	partitions := splitParallelTransfer(fileLength, len(transferConns))
	transferConns = transferConns[:len(partitions)]
	numTasks := len(partitions)

	logger.Debugf("upload data object in parallel, size(%d), threads(%d)", fileLength, numTasks)

	// open a new file
	handle, err := OpenDataObjectForPutParallel(controlConn, irodsPath, resource, "w+", common.OPER_TYPE_NONE, numTasks, fileLength, keywords)
	if err != nil {
		return err
	}

	replicaToken, resourceHierarchy, err := GetReplicaAccessInfo(controlConn, handle)
	if err != nil {
		_ = CloseDataObject(controlConn, handle)
		return err
	}

	logger.Debugf("replicaToken %s, resourceHierarchy %s", replicaToken, resourceHierarchy)

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	totalBytesUploaded := int64(0)
	if transferCallback != nil {
		transferCallback("upload", atomic.LoadInt64(&totalBytesUploaded), fileLength)
	}

	uploadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("uploading data object partition")

		defer taskWaitGroup.Done()

		// open the file with read-write mode
		// to not seek to end
		taskHandle, _, taskErr := OpenDataObjectWithReplicaToken(transferConn, irodsPath, resource, "w", replicaToken, resourceHierarchy, numTasks, fileLength, keywords)
		if taskErr != nil {
			reportParallelTransferError(errChan, taskErr)
			return
		}
		defer func() {
			errClose := CloseDataObjectReplica(transferConn, taskHandle)
			if errClose != nil {
				reportParallelTransferError(errChan, errClose)
			}
		}()

		f, taskErr := os.OpenFile(localPath, os.O_RDONLY, 0)
		if taskErr != nil {
			reportParallelTransferError(errChan, errors.Wrapf(taskErr, "failed to open file %q", localPath))
			return
		}
		defer func() {
			_ = f.Close()
		}()

		taskNewOffset, taskErr := SeekDataObject(transferConn, taskHandle, taskOffset, types.SeekSet)
		if taskErr != nil {
			reportParallelTransferError(errChan, taskErr)
			return
		}

		if taskNewOffset != taskOffset {
			reportParallelTransferError(errChan, errors.Errorf("failed to seek to target offset %d", taskOffset))
			return
		}

		// copy
		// read blocks from the local file in background, so that reading the next block from disk
		// overlaps with sending the current one to the server
		blockReader := newParallelUploadReader(f, localPath, taskOffset, taskLength, parallelUploadReadBufferDepth, common.ReadWriteBufferSize)
		defer func() {
			_ = blockReader.Close()
		}()

		var taskWriteErr error
		for {
			block, taskReadErr := blockReader.Next()
			if taskReadErr != nil {
				taskWriteErr = taskReadErr
				break
			}

			if block == nil {
				// read the whole partition
				break
			}

			taskWriteErr = WriteDataObjectWithTrackerCallBack(transferConn, taskHandle, block.buffer[:block.length], nil)
			blockReader.Release(block)
			if taskWriteErr != nil {
				break
			}

			atomic.AddInt64(&totalBytesUploaded, int64(block.length))
			if transferCallback != nil {
				transferCallback("upload", atomic.LoadInt64(&totalBytesUploaded), fileLength)
			}
		}

		if taskWriteErr != nil {
			reportParallelTransferError(errChan, taskWriteErr)
		}
	}

	for i, partition := range partitions {
		taskWaitGroup.Add(1)
		go uploadTask(i, transferConns[i], partition.offset, partition.length)
	}

	taskWaitGroup.Wait()

	if len(errChan) > 0 {
		_ = CloseDataObject(controlConn, handle)
		return <-errChan
	}

	err = CloseDataObject(controlConn, handle)
	if err != nil {
		return err
	}

	// replicate
	if replicate {
		err = ReplicateDataObject(controlConn, irodsPath, "", true, false)
		if err != nil {
			return err
		}
	}

	return nil
}

// DownloadDataObjectToBuffer downloads a data object at the iRODS path to buffer
func DownloadDataObjectToBuffer(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, buffer *bytes.Buffer, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := sess.GetLogger().WithFields(log.Fields{
		"irods_path": dataObject.Path,
		"resource":   resource,
	})

	logger.Debug("download data object")

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	conn, err := sess.AcquireConnection(true)
	if err != nil {
		return errors.Wrapf(err, "failed to get connection")
	}

	defer func() {
		_ = sess.ReturnConnection(conn)
	}()

	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	handle, _, err := OpenDataObject(conn, dataObject.Path, resource, "r", keywords)
	if err != nil {
		return errors.Wrapf(err, "failed to open data object %q", dataObject.Path)
	}
	defer func() {
		_ = CloseDataObject(conn, handle)
	}()

	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	// block read call-back
	var blockReadCallback common.TransferTrackerCallback
	if transferCallback != nil {
		blockReadCallback = func(taskName string, processed int64, total int64) {
			transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded)+processed, dataObject.Size)
		}
	}

	buffer2 := make([]byte, common.ReadWriteBufferSize)
	var writeErr error
	// copy
	for {
		bytesRead, readErr := ReadDataObjectWithTrackerCallBack(conn, handle, buffer2, blockReadCallback)
		if bytesRead > 0 {
			_, writeErr = buffer.Write(buffer2[:bytesRead])
			if writeErr != nil {
				break
			}

			atomic.AddInt64(&totalBytesDownloaded, int64(bytesRead))
		}

		if readErr != nil {
			if readErr == io.EOF {
				break
			} else {
				return errors.Wrapf(readErr, "failed to read data object %q", dataObject.Path)
			}
		}
	}

	if writeErr != nil {
		return writeErr
	}

	return nil
}

// DownloadDataObjectToBufferWithConnection downloads a data object at the iRODS path to buffer
func DownloadDataObjectToBufferWithConnection(conn *connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, buffer *bytes.Buffer, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	if conn == nil || !conn.IsConnected() {
		return errors.Errorf("connection is nil or disconnected")
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conn.GetAccount()
		resource = account.DefaultResource
	}

	handle, _, err := OpenDataObject(conn, dataObject.Path, resource, "r", keywords)
	if err != nil {
		return errors.Wrapf(err, "failed to open data object %q", dataObject.Path)
	}
	defer func() {
		_ = CloseDataObject(conn, handle)
	}()

	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	// block read call-back
	var blockReadCallback common.TransferTrackerCallback
	if transferCallback != nil {
		blockReadCallback = func(taskName string, processed int64, total int64) {
			transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded)+processed, dataObject.Size)
		}
	}

	buffer2 := make([]byte, common.ReadWriteBufferSize)
	var writeErr error
	// copy
	for {
		bytesRead, readErr := ReadDataObjectWithTrackerCallBack(conn, handle, buffer2, blockReadCallback)
		if bytesRead > 0 {
			_, writeErr = buffer.Write(buffer2[:bytesRead])
			if writeErr != nil {
				break
			}

			atomic.AddInt64(&totalBytesDownloaded, int64(bytesRead))
		}

		if readErr != nil {
			if readErr == io.EOF {
				break
			} else {
				return errors.Wrapf(readErr, "failed to read data object %q", dataObject.Path)
			}
		}
	}

	if writeErr != nil {
		return writeErr
	}

	return nil
}

// DownloadDataObject downloads a data object at the iRODS path to the local path
func DownloadDataObject(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, localPath string, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	return DownloadDataObjectParallel(sess, dataObject, resource, localPath, 1, keywords, transferCallback)
}

// DownloadDataObjectWithConnection downloads a data object at the iRODS path to the local path
func DownloadDataObjectWithConnection(conn *connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, localPath string, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	conns := []*connection.IRODSConnection{conn}
	return DownloadDataObjectParallelWithConnections(conns, dataObject, resource, localPath, keywords, transferCallback)
}

// DownloadDataObjectResumable downloads a data object at the iRODS path to the local path with support of transfer resume
func DownloadDataObjectResumable(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, localPath string, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	return DownloadDataObjectParallelResumable(sess, dataObject, resource, localPath, 1, keywords, transferCallback)
}

// DownloadDataObjectResumableWithConnection downloads a data object at the iRODS path to the local path with support of transfer resume
func DownloadDataObjectResumableWithConnection(conn *connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, localPath string, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	conns := []*connection.IRODSConnection{conn}
	return DownloadDataObjectParallelResumableWithConnections(conns, dataObject, resource, localPath, keywords, transferCallback)
}

// DownloadDataObjectParallel downloads a data object at the iRODS path to the local path in parallel
// Partitions a file into n (taskNum) tasks and downloads in parallel
func DownloadDataObjectParallel(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, localPath string, taskNum int, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := sess.GetLogger().WithFields(log.Fields{
		"irods_path": dataObject.Path,
		"resource":   resource,
		"local_path": localPath,
		"task_num":   taskNum,
	})

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	if dataObject.Size == 0 {
		// empty file
		// create an empty file
		f, err := os.Create(localPath)
		if err != nil {
			return errors.Wrapf(err, "failed to create file %q", localPath)
		}
		err = f.Close()
		if err != nil {
			return errors.Wrapf(err, "failed to close file %q", localPath)
		}
		return nil
	}

	numTasks := taskNum
	if numTasks <= 0 {
		numTasks = util.GetNumTasksForParallelTransfer(dataObject.Size)
	}
	// a small file runs in fewer tasks, each moving at least util.TransferTaskMinLength
	numTasks = len(splitParallelTransfer(dataObject.Size, numTasks))

	// acquire all transferConns
	// numTasks transfer transferConns
	// control connection is not needed
	transferConns, err := sess.AcquireConnectionsMulti(numTasks, false)
	if err != nil {
		if len(transferConns) == 0 {
			return errors.Wrapf(err, "failed to get %d connections, got %d", numTasks, len(transferConns))
		}

		logger.WithError(err).Debugf("failed to get %d connections, got %d", numTasks, len(transferConns))
	}

	for _, conn := range transferConns {
		if conn == nil || !conn.IsConnected() {
			for _, conn := range transferConns {
				_ = sess.ReturnConnection(conn)
			}
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// adjust number of tasks
	if numTasks != len(transferConns) {
		logger.Debugf("adjust number of tasks from %d to %d", numTasks, len(transferConns))
		numTasks = len(transferConns)
	}

	// with fewer connections than asked for, the split can come out shorter
	// still, give back the connections no task uses
	partitions := splitParallelTransfer(dataObject.Size, numTasks)
	for _, conn := range transferConns[len(partitions):] {
		_ = sess.ReturnConnection(conn)
	}
	transferConns = transferConns[:len(partitions)]
	numTasks = len(partitions)

	logger.Debugf("downloading data object in parallel %s, size(%d), threads(%d)", dataObject.Path, dataObject.Size, numTasks)

	// create an empty file
	f, err := os.Create(localPath)
	if err != nil {
		for _, conn := range transferConns {
			_ = sess.ReturnConnection(conn)
		}
		return errors.Wrapf(err, "failed to create file %q", localPath)
	}
	err = f.Close()
	if err != nil {
		for _, conn := range transferConns {
			_ = sess.ReturnConnection(conn)
		}
		return errors.Wrapf(err, "failed to close file %q", localPath)
	}

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	currentBytesDownloaded := make([]int64, numTasks)
	bytesDownloaded := make([]int64, numTasks)
	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	downloadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("downloading data object partition")

		atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
		atomic.StoreInt64(&bytesDownloaded[taskID], 0)

		// close transfer connection after use
		defer func() {
			_ = sess.ReturnConnection(transferConn)
			taskWaitGroup.Done()
		}()

		f, openErr := os.OpenFile(localPath, os.O_WRONLY, 0)
		if openErr != nil {
			reportParallelTransferError(errChan, errors.Wrapf(openErr, "failed to open file %q", localPath))
			return
		}
		defer func() {
			_ = f.Close()
		}()

		lastOffset := int64(taskOffset)

		calcProgress := func() {
			newTotal := int64(0)
			for i := 0; i < numTasks; i++ {
				newTotal += atomic.LoadInt64(&currentBytesDownloaded[i])
				newTotal += atomic.LoadInt64(&bytesDownloaded[i])
			}

			atomic.StoreInt64(&totalBytesDownloaded, newTotal)
		}

		blockReadCallback := func(taskName string, processed int64, total int64) {
			if processed > 0 {
				atomic.StoreInt64(&currentBytesDownloaded[taskID], processed)
				calcProgress()

				if transferCallback != nil {
					transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
				}
			}
		}

		taskRemain := taskLength

		// write blocks to the local file in background, so that reading the next block from
		// the network overlaps with writing the current one to disk
		blockWriter := newParallelDownloadWriter(f, localPath, parallelDownloadWriteBufferDepth, common.ReadWriteBufferSize, nil)
		defer func() {
			_ = blockWriter.Close()
		}()

		attempt := func(attemptConn *connection.IRODSConnection) error {
			attemptHandle, _, openErr := OpenDataObject(attemptConn, dataObject.Path, resource, "r", keywords)
			if openErr != nil {
				return openErr
			}

			defer func() {
				if !attemptConn.IsSocketFailed() && attemptConn.IsConnected() {
					_ = CloseDataObject(attemptConn, attemptHandle)
				}
			}()

			// seek to task offset
			if lastOffset > 0 {
				taskLogger.Debugf("resuming downloading data object partition, last offset %d", lastOffset)

				newOffset, seekErr := SeekDataObject(attemptConn, attemptHandle, lastOffset, types.SeekSet)
				if seekErr != nil {
					return errors.Wrapf(seekErr, "failed to seek data object %q to offset %d", dataObject.Path, lastOffset)
				}

				// the local file needs no seek, every block is written with WriteAt
				if newOffset != lastOffset {
					return errors.Errorf("failed to seek data object %q to target offset %d, new offset %d", dataObject.Path, lastOffset, newOffset)
				}
			}

			// copy
			for taskRemain > 0 {
				bufferLen := common.ReadWriteBufferSize
				if taskRemain < int64(bufferLen) {
					bufferLen = int(taskRemain)
				}

				buffer, bufferErr := blockWriter.GetBuffer()
				if bufferErr != nil {
					return bufferErr
				}

				bytesRead, attemptReadErr := ReadDataObjectWithTrackerCallBack(attemptConn, attemptHandle, buffer[:bufferLen], blockReadCallback)
				if bytesRead > 0 {
					attemptWriteErr := blockWriter.Write(buffer, taskOffset+(taskLength-taskRemain), bytesRead)
					if attemptWriteErr != nil {
						return attemptWriteErr
					}

					atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
					atomic.AddInt64(&bytesDownloaded[taskID], int64(bytesRead))

					calcProgress()

					taskRemain -= int64(bytesRead)
					lastOffset += int64(bytesRead)
				} else {
					blockWriter.ReleaseBuffer(buffer)
				}

				if attemptReadErr != nil {
					if attemptReadErr == io.EOF {
						return nil
					}

					return errors.Wrapf(attemptReadErr, "failed to read from data object %q", dataObject.Path)
				}

				if len(errChan) > 0 {
					// other tasks failed
					return errors.Errorf("stop running as other tasks failed")
				}
			}

			return nil
		}

		for {
			attemptErr := attempt(transferConn)

			// make sure every block handed to the writer is on disk before deciding whether to
			// retry, so that lastOffset matches what the local file actually holds
			flushErr := blockWriter.Flush()
			if flushErr != nil {
				reportParallelTransferError(errChan, flushErr)
				return
			}

			if attemptErr == nil {
				// done downloading
				return
			}

			if transferConn.IsSocketFailed() {
				// retry
				taskLogger.WithError(attemptErr).Errorf("socket failed, retrying...")

				connErr := transferConn.Reconnect()
				if connErr != nil {
					reportParallelTransferError(errChan, errors.Wrapf(connErr, "failed to reconnect"))
					return
				}

				if !transferConn.IsConnected() {
					reportParallelTransferError(errChan, errors.Errorf("connection is disconnected"))
					return
				}
			} else {
				// other errors
				reportParallelTransferError(errChan, attemptErr)
				return
			}
		}
	}

	for i, partition := range partitions {
		taskWaitGroup.Add(1)
		go downloadTask(i, transferConns[i], partition.offset, partition.length)
	}

	taskWaitGroup.Wait()

	if len(errChan) > 0 {
		return <-errChan
	}

	return nil
}

// DownloadDataObjectParallelWithConnections downloads a data object at the iRODS path to the local path in parallel
// Partitions a file into n (taskNum) tasks and downloads in parallel
func DownloadDataObjectParallelWithConnections(conns []*connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, localPath string, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	if len(conns) == 0 {
		return errors.Errorf("no connections provided")
	}

	logger := conns[0].GetLogger().WithFields(log.Fields{
		"irods_path": dataObject.Path,
		"resource":   resource,
		"local_path": localPath,
	})

	for _, conn := range conns {
		if conn == nil || !conn.IsConnected() {
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conns[0].GetAccount()
		resource = account.DefaultResource
	}

	if dataObject.Size == 0 {
		// empty file
		// create an empty file
		f, err := os.Create(localPath)
		if err != nil {
			return errors.Wrapf(err, "failed to create file %q", localPath)
		}
		err = f.Close()
		if err != nil {
			return errors.Wrapf(err, "failed to close file %q", localPath)
		}
		return nil
	}

	// a small file runs in fewer tasks than there are connections, each moving
	// at least util.TransferTaskMinLength
	partitions := splitParallelTransfer(dataObject.Size, len(conns))
	transferConns := conns[:len(partitions)]
	numTasks := len(partitions)

	logger.Debugf("downloading data object in parallel, size(%d), threads(%d)", dataObject.Size, numTasks)

	// create an empty file
	f, err := os.Create(localPath)
	if err != nil {
		return errors.Wrapf(err, "failed to create file %q", localPath)
	}
	err = f.Close()
	if err != nil {
		return errors.Wrapf(err, "failed to close file %q", localPath)
	}

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	currentBytesDownloaded := make([]int64, numTasks)
	bytesDownloaded := make([]int64, numTasks)
	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	downloadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("downloading data object partition")

		atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
		atomic.StoreInt64(&bytesDownloaded[taskID], 0)

		defer taskWaitGroup.Done()

		f, openErr := os.OpenFile(localPath, os.O_WRONLY, 0)
		if openErr != nil {
			reportParallelTransferError(errChan, errors.Wrapf(openErr, "failed to open file %q", localPath))
			return
		}
		defer func() {
			_ = f.Close()
		}()

		lastOffset := int64(taskOffset)

		calcProgress := func() {
			newTotal := int64(0)
			for i := 0; i < numTasks; i++ {
				newTotal += atomic.LoadInt64(&currentBytesDownloaded[i])
				newTotal += atomic.LoadInt64(&bytesDownloaded[i])
			}

			atomic.StoreInt64(&totalBytesDownloaded, newTotal)
		}

		blockReadCallback := func(taskName string, processed int64, total int64) {
			if processed > 0 {
				atomic.StoreInt64(&currentBytesDownloaded[taskID], processed)
				calcProgress()

				if transferCallback != nil {
					transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
				}
			}
		}

		taskRemain := taskLength

		// write blocks to the local file in background, so that reading the next block from
		// the network overlaps with writing the current one to disk
		blockWriter := newParallelDownloadWriter(f, localPath, parallelDownloadWriteBufferDepth, common.ReadWriteBufferSize, nil)
		defer func() {
			_ = blockWriter.Close()
		}()

		attempt := func(attemptConn *connection.IRODSConnection) error {
			attemptHandle, _, openErr := OpenDataObject(attemptConn, dataObject.Path, resource, "r", keywords)
			if openErr != nil {
				return openErr
			}

			defer func() {
				if !attemptConn.IsSocketFailed() && attemptConn.IsConnected() {
					_ = CloseDataObject(attemptConn, attemptHandle)
				}
			}()

			// seek to task offset
			if lastOffset > 0 {
				taskLogger.Debugf("resuming downloading data object partition, last offset %d", lastOffset)

				newOffset, seekErr := SeekDataObject(attemptConn, attemptHandle, lastOffset, types.SeekSet)
				if seekErr != nil {
					return errors.Wrapf(seekErr, "failed to seek data object %q to offset %d", dataObject.Path, lastOffset)
				}

				// the local file needs no seek, every block is written with WriteAt
				if newOffset != lastOffset {
					return errors.Errorf("failed to seek data object %q to target offset %d, new offset %d", dataObject.Path, lastOffset, newOffset)
				}
			}

			// copy
			for taskRemain > 0 {
				bufferLen := common.ReadWriteBufferSize
				if taskRemain < int64(bufferLen) {
					bufferLen = int(taskRemain)
				}

				buffer, bufferErr := blockWriter.GetBuffer()
				if bufferErr != nil {
					return bufferErr
				}

				bytesRead, attemptReadErr := ReadDataObjectWithTrackerCallBack(attemptConn, attemptHandle, buffer[:bufferLen], blockReadCallback)
				if bytesRead > 0 {
					attemptWriteErr := blockWriter.Write(buffer, taskOffset+(taskLength-taskRemain), bytesRead)
					if attemptWriteErr != nil {
						return attemptWriteErr
					}

					atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
					atomic.AddInt64(&bytesDownloaded[taskID], int64(bytesRead))

					calcProgress()

					taskRemain -= int64(bytesRead)
					lastOffset += int64(bytesRead)
				} else {
					blockWriter.ReleaseBuffer(buffer)
				}

				if attemptReadErr != nil {
					if attemptReadErr == io.EOF {
						return nil
					}

					return errors.Wrapf(attemptReadErr, "failed to read from data object %q", dataObject.Path)
				}

				if len(errChan) > 0 {
					// other tasks failed
					return errors.Errorf("stop running as other tasks failed")
				}
			}

			return nil
		}

		for {
			attemptErr := attempt(transferConn)

			// make sure every block handed to the writer is on disk before deciding whether to
			// retry, so that lastOffset matches what the local file actually holds
			flushErr := blockWriter.Flush()
			if flushErr != nil {
				reportParallelTransferError(errChan, flushErr)
				return
			}

			if attemptErr == nil {
				// done downloading
				return
			}

			if transferConn.IsSocketFailed() {
				// retry
				taskLogger.WithError(attemptErr).Errorf("socket failed, retrying...")

				connErr := transferConn.Reconnect()
				if connErr != nil {
					reportParallelTransferError(errChan, errors.Wrapf(connErr, "failed to reconnect"))
					return
				}

				if !transferConn.IsConnected() {
					reportParallelTransferError(errChan, errors.Errorf("connection is disconnected"))
					return
				}
			} else {
				// other errors
				reportParallelTransferError(errChan, attemptErr)
				return
			}
		}
	}

	for i, partition := range partitions {
		taskWaitGroup.Add(1)
		go downloadTask(i, transferConns[i], partition.offset, partition.length)
	}

	taskWaitGroup.Wait()

	if len(errChan) > 0 {
		return <-errChan
	}

	return nil
}

// parallelDownloadBuffersPerTask is the default number of block buffers for each download task. With two, a task
// reads its next block while blockReadyCallback handles the last one, instead of waiting for the buffer to come back.
const parallelDownloadBuffersPerTask = 2

// adjustNumBuffersForParallelDownload gives parallelDownloadBuffersPerTask buffers per task when numBuffers is not
// set, and raises numBuffers to one per task otherwise. The buffers are shared by all tasks, so with fewer than
// one each some tasks sit idle waiting for one.
func adjustNumBuffersForParallelDownload(numBuffers int, numTasks int) int {
	if numBuffers <= 0 {
		return numTasks * parallelDownloadBuffersPerTask
	}
	if numBuffers < numTasks {
		return numTasks
	}
	return numBuffers
}

// DownloadDataObjectWithCallback downloads a data object and delivers data blocks via callback.
// Blocks are read sequentially and dispatched to blockReadyCallback concurrently using a pool of numBuffers buffers.
func DownloadDataObjectWithCallback(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, blockSize int, numBuffers int, blockReadyCallback common.DataObjectBlockCallback, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	return DownloadDataObjectParallelWithCallback(sess, dataObject, resource, blockSize, numBuffers, blockReadyCallback, 1, keywords, transferCallback)
}

// DownloadDataObjectWithCallbackWithConnection downloads a data object and delivers data blocks via callback using a provided connection.
func DownloadDataObjectWithCallbackWithConnection(conn *connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, blockSize int, numBuffers int, blockReadyCallback common.DataObjectBlockCallback, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	conns := []*connection.IRODSConnection{conn}
	return DownloadDataObjectParallelWithCallbackWithConnections(conns, dataObject, resource, blockSize, numBuffers, blockReadyCallback, keywords, transferCallback)
}

// DownloadDataObjectParallelWithCallback downloads a data object in parallel and delivers data blocks via callback.
func DownloadDataObjectParallelWithCallback(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, blockSize int, numBuffers int, blockReadyCallback common.DataObjectBlockCallback, taskNum int, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	return DownloadDataObjectBlocksParallelWithCallback(sess, dataObject, resource, blockSize, numBuffers, 0, nil, blockReadyCallback, taskNum, keywords, transferCallback)
}

// DownloadDataObjectBlocksParallelWithCallback downloads the blocks of a data object from startBlock to the last one in parallel
// and delivers them via callback. The blocks are partitioned among taskNum tasks, and each task reads its blocks in order.
// skipBlockCallback, if given, is asked right before each block is read; a block it skips is not transferred, and the task
// seeks past it. Skipped blocks count as transferred for transferCallback, so the progress still reaches the data object size.
// numBuffers is the number of block buffers shared by the tasks, which bounds the blocks held in memory awaiting
// blockReadyCallback. Zero or less gives two per task, and it is raised to one per task, so the memory used is at
// least blockSize for each task.
func DownloadDataObjectBlocksParallelWithCallback(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, blockSize int, numBuffers int, startBlock int64, skipBlockCallback common.DataObjectBlockSkipCallback, blockReadyCallback common.DataObjectBlockCallback, taskNum int, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := sess.GetLogger().WithFields(log.Fields{
		"irods_path":  dataObject.Path,
		"resource":    resource,
		"block_size":  blockSize,
		"num_buffers": numBuffers,
		"start_block": startBlock,
		"task_num":    taskNum,
	})

	if blockSize <= 0 {
		return errors.Errorf("invalid block size %d", blockSize)
	}

	if startBlock < 0 {
		return errors.Errorf("invalid start block %d", startBlock)
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	if dataObject.Size == 0 {
		// empty file
		return nil
	}

	totalBlocks := dataObject.Size / int64(blockSize)
	if dataObject.Size%int64(blockSize) > 0 {
		totalBlocks++
	}

	if startBlock >= totalBlocks {
		// nothing to download
		return nil
	}

	blocksToDownload := totalBlocks - startBlock

	numTasks := taskNum
	if numTasks <= 0 {
		numTasks = util.GetNumTasksForParallelTransfer(dataObject.Size)
	}

	// a task gets at least one block, and at least util.TransferTaskMinLength
	if maxTasks := util.GetMaxNumTasksForParallelTransfer(dataObject.Size - startBlock*int64(blockSize)); numTasks > maxTasks {
		numTasks = maxTasks
	}
	if int64(numTasks) > blocksToDownload {
		numTasks = int(blocksToDownload)
	}

	// acquire all transferConns
	// numTasks transfer transferConns
	// control connection is not needed
	transferConns, err := sess.AcquireConnectionsMulti(numTasks, false)
	if err != nil {
		if len(transferConns) == 0 {
			return errors.Wrapf(err, "failed to get %d connections, got %d", numTasks, len(transferConns))
		}

		logger.WithError(err).Debugf("failed to get %d connections, got %d", numTasks, len(transferConns))
	}

	for _, conn := range transferConns {
		if conn == nil || !conn.IsConnected() {
			for _, conn := range transferConns {
				_ = sess.ReturnConnection(conn)
			}
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// adjust number of tasks
	if numTasks != len(transferConns) {
		logger.Debugf("adjust number of tasks from %d to %d", numTasks, len(transferConns))
		numTasks = len(transferConns)
	}

	logger.Debugf("downloading data object blocks in parallel with callback, size(%d), blocks(%d-%d), threads(%d)", dataObject.Size, startBlock, totalBlocks-1, numTasks)

	// shared buffer pool
	numBuffers = adjustNumBuffersForParallelDownload(numBuffers, numTasks)
	pool := make(chan []byte, numBuffers)
	for i := 0; i < numBuffers; i++ {
		pool <- make([]byte, blockSize)
	}

	callbackWg := sync.WaitGroup{}

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	currentBytesDownloaded := make([]int64, numTasks)
	bytesDownloaded := make([]int64, numTasks)
	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	downloadTask := func(taskID int, transferConn *connection.IRODSConnection, taskStartBlock int64, taskEndBlock int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":          taskID,
			"task_start_block": taskStartBlock,
			"task_end_block":   taskEndBlock,
		})

		taskLogger.Debug("downloading data object partition")

		atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
		atomic.StoreInt64(&bytesDownloaded[taskID], 0)

		// close transfer connection after use
		defer func() {
			_ = sess.ReturnConnection(transferConn)
			taskWaitGroup.Done()
		}()

		nextBlock := taskStartBlock

		calcProgress := func() {
			newTotal := int64(0)
			for i := 0; i < numTasks; i++ {
				newTotal += atomic.LoadInt64(&currentBytesDownloaded[i])
				newTotal += atomic.LoadInt64(&bytesDownloaded[i])
			}

			atomic.StoreInt64(&totalBytesDownloaded, newTotal)
		}

		reportProgress := func() {
			calcProgress()

			if transferCallback != nil {
				transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
			}
		}

		blockReadCallback := func(taskName string, processed int64, total int64) {
			if processed > 0 {
				atomic.StoreInt64(&currentBytesDownloaded[taskID], processed)
				reportProgress()
			}
		}

		attempt := func(attemptConn *connection.IRODSConnection) error {
			attemptHandle, _, openErr := OpenDataObject(attemptConn, dataObject.Path, resource, "r", keywords)
			if openErr != nil {
				return openErr
			}

			defer func() {
				if !attemptConn.IsSocketFailed() && attemptConn.IsConnected() {
					_ = CloseDataObject(attemptConn, attemptHandle)
				}
			}()

			// a new handle starts at the beginning of the data object
			handleOffset := int64(0)

			// copy
			for nextBlock < taskEndBlock {
				// check for callback error or other task errors
				if len(errChan) > 0 {
					return errors.Errorf("stop running as other tasks failed")
				}

				blockOffset := nextBlock * int64(blockSize)
				readLen := int64(blockSize)
				if dataObject.Size-blockOffset < readLen {
					readLen = dataObject.Size - blockOffset
				}

				if skipBlockCallback != nil && skipBlockCallback(nextBlock) {
					atomic.AddInt64(&bytesDownloaded[taskID], readLen)
					reportProgress()

					nextBlock++
					continue
				}

				// seek when the block does not follow the last one read
				if handleOffset != blockOffset {
					newOffset, seekErr := SeekDataObject(attemptConn, attemptHandle, blockOffset, types.SeekSet)
					if seekErr != nil {
						return errors.Wrapf(seekErr, "failed to seek data object %q to offset %d", dataObject.Path, blockOffset)
					}

					if newOffset != blockOffset {
						return errors.Errorf("failed to seek to target offset %d", blockOffset)
					}

					handleOffset = blockOffset
				}

				// acquire buffer from pool
				buf := <-pool

				bytesRead, attemptReadErr := ReadDataObjectWithTrackerCallBack(attemptConn, attemptHandle, buf[:readLen], blockReadCallback)
				if bytesRead > 0 {
					data := buf[:bytesRead]

					atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
					atomic.AddInt64(&bytesDownloaded[taskID], int64(bytesRead))

					calcProgress()

					handleOffset += int64(bytesRead)

					callbackWg.Add(1)
					go func() {
						defer func() {
							pool <- buf
							callbackWg.Done()
						}()

						if blockReadyCallback != nil {
							if err := blockReadyCallback(data, blockOffset); err != nil {
								reportParallelTransferError(errChan, err)
								return
							}
						}
					}()
				} else {
					pool <- buf
				}

				if attemptReadErr != nil {
					if attemptReadErr == io.EOF {
						return nil
					}

					return errors.Wrapf(attemptReadErr, "failed to read from data object %q", dataObject.Path)
				}

				nextBlock++

				if len(errChan) > 0 {
					// other tasks failed
					return errors.Errorf("stop running as other tasks failed")
				}
			}

			return nil
		}

		for {
			attemptErr := attempt(transferConn)
			if attemptErr == nil {
				// done downloading
				return
			}

			if transferConn.IsSocketFailed() {
				// retry
				taskLogger.WithError(attemptErr).Errorf("socket failed, retrying...")

				connErr := transferConn.Reconnect()
				if connErr != nil {
					reportParallelTransferError(errChan, errors.Wrapf(connErr, "failed to reconnect"))
					return
				}

				if !transferConn.IsConnected() {
					reportParallelTransferError(errChan, errors.Errorf("connection is disconnected"))
					return
				}
			} else {
				// other errors
				reportParallelTransferError(errChan, attemptErr)
				return
			}
		}
	}

	blocksPerThread := blocksToDownload / int64(numTasks)

	taskStartBlock := startBlock

	for i := 0; i < numTasks; i++ {
		taskWaitGroup.Add(1)

		taskEndBlock := taskStartBlock + blocksPerThread
		if i == numTasks-1 {
			// last thread gets the remainder
			taskEndBlock = totalBlocks
		}

		go downloadTask(i, transferConns[i], taskStartBlock, taskEndBlock)
		taskStartBlock = taskEndBlock
	}

	taskWaitGroup.Wait()
	callbackWg.Wait()

	if len(errChan) > 0 {
		return <-errChan
	}

	return nil
}

// DownloadDataObjectParallelWithCallbackWithConnections downloads a data object in parallel and delivers data blocks via callback using provided connections.
func DownloadDataObjectParallelWithCallbackWithConnections(conns []*connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, blockSize int, numBuffers int, blockReadyCallback common.DataObjectBlockCallback, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	if len(conns) == 0 {
		return errors.Errorf("no connections provided")
	}

	logger := conns[0].GetLogger().WithFields(log.Fields{
		"irods_path":  dataObject.Path,
		"resource":    resource,
		"block_size":  blockSize,
		"num_buffers": numBuffers,
	})

	for _, conn := range conns {
		if conn == nil || !conn.IsConnected() {
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conns[0].GetAccount()
		resource = account.DefaultResource
	}

	if dataObject.Size == 0 {
		// empty file
		return nil
	}

	// a task gets at least one block, and at least util.TransferTaskMinLength
	numTasks := len(conns)
	if maxTasks := util.GetMaxNumTasksForParallelTransfer(dataObject.Size); numTasks > maxTasks {
		numTasks = maxTasks
	}
	totalBlocks := dataObject.Size / int64(blockSize)
	if dataObject.Size%int64(blockSize) > 0 {
		totalBlocks++
	}
	if int64(numTasks) > totalBlocks {
		numTasks = int(totalBlocks)
	}
	transferConns := conns[:numTasks]

	logger.Debugf("downloading data object in parallel with callback, size(%d), threads(%d)", dataObject.Size, numTasks)

	// shared buffer pool
	numBuffers = adjustNumBuffersForParallelDownload(numBuffers, numTasks)
	pool := make(chan []byte, numBuffers)
	for i := 0; i < numBuffers; i++ {
		pool <- make([]byte, blockSize)
	}

	callbackWg := sync.WaitGroup{}

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	currentBytesDownloaded := make([]int64, numTasks)
	bytesDownloaded := make([]int64, numTasks)
	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	downloadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("downloading data object partition")

		atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
		atomic.StoreInt64(&bytesDownloaded[taskID], 0)

		defer taskWaitGroup.Done()

		lastOffset := int64(taskOffset)

		calcProgress := func() {
			newTotal := int64(0)
			for i := 0; i < numTasks; i++ {
				newTotal += atomic.LoadInt64(&currentBytesDownloaded[i])
				newTotal += atomic.LoadInt64(&bytesDownloaded[i])
			}

			atomic.StoreInt64(&totalBytesDownloaded, newTotal)
		}

		blockReadCallback := func(taskName string, processed int64, total int64) {
			if processed > 0 {
				atomic.StoreInt64(&currentBytesDownloaded[taskID], processed)
				calcProgress()

				if transferCallback != nil {
					transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
				}
			}
		}

		taskRemain := taskLength

		attempt := func(attemptConn *connection.IRODSConnection) error {
			attemptHandle, _, openErr := OpenDataObject(attemptConn, dataObject.Path, resource, "r", keywords)
			if openErr != nil {
				return openErr
			}

			defer func() {
				if !attemptConn.IsSocketFailed() && attemptConn.IsConnected() {
					_ = CloseDataObject(attemptConn, attemptHandle)
				}
			}()

			// seek to last offset
			if lastOffset > 0 {
				taskLogger.Debugf("resuming downloading data object partition, last offset %d", lastOffset)

				newOffset, seekErr := SeekDataObject(attemptConn, attemptHandle, lastOffset, types.SeekSet)
				if seekErr != nil {
					return errors.Wrapf(seekErr, "failed to seek data object %q to offset %d", dataObject.Path, lastOffset)
				}

				if newOffset != lastOffset {
					return errors.Errorf("failed to seek to target offset %d", lastOffset)
				}
			}

			// copy
			for taskRemain > 0 {
				// check for other task errors
				if len(errChan) > 0 {
					return errors.Errorf("stop running as other tasks failed")
				}

				// acquire buffer from pool
				buf := <-pool

				readLen := blockSize
				if taskRemain < int64(readLen) {
					readLen = int(taskRemain)
				}

				bytesRead, attemptReadErr := ReadDataObjectWithTrackerCallBack(attemptConn, attemptHandle, buf[:readLen], blockReadCallback)
				if bytesRead > 0 {
					data := buf[:bytesRead]
					blockOffset := lastOffset

					atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
					atomic.AddInt64(&bytesDownloaded[taskID], int64(bytesRead))

					calcProgress()

					taskRemain -= int64(bytesRead)
					lastOffset += int64(bytesRead)

					callbackWg.Add(1)
					go func() {
						defer func() {
							pool <- buf
							callbackWg.Done()
						}()

						if blockReadyCallback != nil {
							if err := blockReadyCallback(data, blockOffset); err != nil {
								reportParallelTransferError(errChan, err)
								return
							}
						}
					}()
				} else {
					pool <- buf
				}

				if attemptReadErr != nil {
					if attemptReadErr == io.EOF {
						return nil
					}

					return errors.Wrapf(attemptReadErr, "failed to read from data object %q", dataObject.Path)
				}

				if len(errChan) > 0 {
					// other tasks failed
					return errors.Errorf("stop running as other tasks failed")
				}
			}

			return nil
		}

		for {
			attemptErr := attempt(transferConn)
			if attemptErr == nil {
				// done downloading
				return
			}

			if transferConn.IsSocketFailed() {
				// retry
				taskLogger.WithError(attemptErr).Errorf("socket failed, retrying...")

				connErr := transferConn.Reconnect()
				if connErr != nil {
					reportParallelTransferError(errChan, errors.Wrapf(connErr, "failed to reconnect"))
					return
				}

				if !transferConn.IsConnected() {
					reportParallelTransferError(errChan, errors.Errorf("connection is disconnected"))
					return
				}
			} else {
				// other errors
				reportParallelTransferError(errChan, attemptErr)
				return
			}
		}
	}

	blocksPerThread := totalBlocks / int64(numTasks)

	offset := int64(0)

	for i := 0; i < numTasks; i++ {
		taskWaitGroup.Add(1)

		taskLength := blocksPerThread * int64(blockSize)
		if i == numTasks-1 {
			// last thread gets the remainder
			taskLength = dataObject.Size - offset
		}

		go downloadTask(i, transferConns[i], offset, taskLength)
		offset += taskLength
	}

	taskWaitGroup.Wait()
	callbackWg.Wait()

	if len(errChan) > 0 {
		return <-errChan
	}

	return nil
}

// DownloadDataObjectParallelResumable downloads a data object at the iRODS path to the local path in parallel with support of transfer resume
// Partitions a file into n (taskNum) tasks and downloads in parallel
// TODO: Need to partition a file in small chunks so that different number of tasks can be used to continue downloading
func DownloadDataObjectParallelResumable(sess *session.IRODSSession, dataObject *types.IRODSDataObject, resource string, localPath string, taskNum int, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	logger := sess.GetLogger().WithFields(log.Fields{
		"irods_path": dataObject.Path,
		"resource":   resource,
		"local_path": localPath,
		"task_num":   taskNum,
	})

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := sess.GetAccount()
		resource = account.DefaultResource
	}

	if dataObject.Size == 0 {
		// empty file
		// create an empty file
		f, err := os.Create(localPath)
		if err != nil {
			return errors.Wrapf(err, "failed to create file %q", localPath)
		}
		err = f.Close()
		if err != nil {
			return errors.Wrapf(err, "failed to close file %q", localPath)
		}
		return nil
	}

	numTasks := taskNum
	if numTasks <= 0 {
		numTasks = util.GetNumTasksForParallelTransfer(dataObject.Size)
	}
	// a small file runs in fewer tasks, each moving at least util.TransferTaskMinLength
	numTasks = len(splitParallelTransfer(dataObject.Size, numTasks))

	// acquire all transferConns
	// numTasks transfer transferConns
	// control connection is not needed
	transferConns, err := sess.AcquireConnectionsMulti(numTasks, false)
	if err != nil {
		if len(transferConns) == 0 {
			return errors.Wrapf(err, "failed to get %d connections, got %d", numTasks, len(transferConns))
		}

		logger.WithError(err).Debugf("failed to get %d connections, got %d", numTasks, len(transferConns))
	}

	for _, conn := range transferConns {
		if conn == nil || !conn.IsConnected() {
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// adjust number of tasks
	if numTasks != len(transferConns) {
		logger.Debugf("adjust number of tasks from %d to %d", numTasks, len(transferConns))
		numTasks = len(transferConns)
	}

	// with fewer connections than asked for, the split can come out shorter
	// still, give back the connections no task uses
	partitions := splitParallelTransfer(dataObject.Size, numTasks)
	for _, conn := range transferConns[len(partitions):] {
		_ = sess.ReturnConnection(conn)
	}
	transferConns = transferConns[:len(partitions)]
	numTasks = len(partitions)

	// create transfer status
	transferStatusLocal, err := GetOrNewDataObjectTransferStatusLocal(localPath, dataObject.Size, numTasks)
	if err != nil {
		return errors.Wrapf(err, "failed to read transfer status file for %q", localPath)
	}

	logger.Debugf("downloading data object in parallel, size(%d), threads(%d)", dataObject.Size, numTasks)

	err = transferStatusLocal.CreateStatusFile()
	if err != nil {
		return errors.Wrapf(err, "failed to create transfer status file for %q", localPath)
	}

	err = transferStatusLocal.WriteHeader()
	if err != nil {
		transferStatusLocal.CloseStatusFile() //nolint
		return errors.Wrapf(err, "failed to write transfer status file header for %q", localPath)
	}

	// create an empty file
	f, err := os.OpenFile(localPath, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		return errors.Wrapf(err, "failed to create file %q", localPath)
	}
	err = f.Close()
	if err != nil {
		return errors.Wrapf(err, "failed to close file %q", localPath)
	}

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	currentBytesDownloaded := make([]int64, numTasks)
	bytesDownloaded := make([]int64, numTasks)
	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	downloadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("downloading data object partition")

		atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
		atomic.StoreInt64(&bytesDownloaded[taskID], 0)

		// close transfer connection after use
		defer func() {
			_ = sess.ReturnConnection(transferConn)
			taskWaitGroup.Done()
		}()

		f, openErr := os.OpenFile(localPath, os.O_WRONLY, 0)
		if openErr != nil {
			reportParallelTransferError(errChan, errors.Wrapf(openErr, "failed to open file %q", localPath))
			return
		}
		defer func() {
			_ = f.Close()
		}()

		// find last failure point
		transferStatus := transferStatusLocal.GetStatus()
		lastOffset := int64(taskOffset)
		if transferStatus != nil {
			if transferStatusEntry, ok := transferStatus.StatusMap[taskOffset]; ok {
				lastOffset = transferStatusEntry.StartOffset + transferStatusEntry.CompletedLength
			}
		}

		calcProgress := func() {
			newTotal := int64(0)
			for i := 0; i < numTasks; i++ {
				newTotal += atomic.LoadInt64(&currentBytesDownloaded[i])
				newTotal += atomic.LoadInt64(&bytesDownloaded[i])
			}

			atomic.StoreInt64(&totalBytesDownloaded, newTotal)
		}

		blockReadCallback := func(taskName string, processed int64, total int64) {
			if processed > 0 {
				atomic.StoreInt64(&currentBytesDownloaded[taskID], processed)
				calcProgress()

				if transferCallback != nil {
					transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
				}
			}
		}

		if lastOffset-taskOffset > 0 {
			atomic.AddInt64(&bytesDownloaded[taskID], lastOffset-taskOffset)
			calcProgress()
		}

		taskRemain := taskLength - (lastOffset - taskOffset)

		// write blocks to the local file in background, so that reading the next block from
		// the network overlaps with writing the current one to disk.
		// the transfer status is updated from the writer, after the block lands on disk, so that
		// a checkpoint never points past the data that was actually written
		blockWriter := newParallelDownloadWriter(f, localPath, parallelDownloadWriteBufferDepth, common.ReadWriteBufferSize, func(offset int64, length int) {
			// write status
			transferStatusEntry := &DataObjectTransferStatusEntry{
				StartOffset:     taskOffset,
				Length:          taskLength,
				CompletedLength: (offset - taskOffset) + int64(length),
			}
			transferStatusLocal.WriteStatus(transferStatusEntry) //nolint
		})
		defer func() {
			_ = blockWriter.Close()
		}()

		attempt := func(attemptConn *connection.IRODSConnection) error {
			attemptHandle, _, openErr := OpenDataObject(attemptConn, dataObject.Path, resource, "r", keywords)
			if openErr != nil {
				return openErr
			}

			defer func() {
				if !attemptConn.IsSocketFailed() && attemptConn.IsConnected() {
					_ = CloseDataObject(attemptConn, attemptHandle)
				}
			}()

			// seek to last offset
			if lastOffset > 0 {
				taskLogger.Debugf("resuming downloading data object partition, last offset %d", lastOffset)

				newOffset, seekErr := SeekDataObject(attemptConn, attemptHandle, lastOffset, types.SeekSet)
				if seekErr != nil {
					return errors.Wrapf(seekErr, "failed to seek data object %q to offset %d", dataObject.Path, lastOffset)
				}

				// the local file needs no seek, every block is written with WriteAt
				if newOffset != lastOffset {
					return errors.Errorf("failed to seek data object %q to target offset %d, new offset %d", dataObject.Path, lastOffset, newOffset)
				}
			}

			// copy
			for taskRemain > 0 {
				bufferLen := common.ReadWriteBufferSize
				if taskRemain < int64(bufferLen) {
					bufferLen = int(taskRemain)
				}

				buffer, bufferErr := blockWriter.GetBuffer()
				if bufferErr != nil {
					return bufferErr
				}

				bytesRead, attemptReadErr := ReadDataObjectWithTrackerCallBack(attemptConn, attemptHandle, buffer[:bufferLen], blockReadCallback)
				if bytesRead > 0 {
					attemptWriteErr := blockWriter.Write(buffer, taskOffset+(taskLength-taskRemain), bytesRead)
					if attemptWriteErr != nil {
						return attemptWriteErr
					}

					atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
					atomic.AddInt64(&bytesDownloaded[taskID], int64(bytesRead))

					calcProgress()

					taskRemain -= int64(bytesRead)
					lastOffset += int64(bytesRead)
				} else {
					blockWriter.ReleaseBuffer(buffer)
				}

				if attemptReadErr != nil {
					if attemptReadErr == io.EOF {
						return nil
					}

					return errors.Wrapf(attemptReadErr, "failed to read from data object %q", dataObject.Path)
				}

				if len(errChan) > 0 {
					// other tasks failed
					return errors.Errorf("stop running as other tasks failed")
				}
			}

			return nil
		}

		for {
			attemptErr := attempt(transferConn)

			// make sure every block handed to the writer is on disk before deciding whether to
			// retry, so that lastOffset matches what the local file actually holds
			flushErr := blockWriter.Flush()
			if flushErr != nil {
				reportParallelTransferError(errChan, flushErr)
				return
			}

			if attemptErr == nil {
				// done downloading
				return
			}

			if transferConn.IsSocketFailed() {
				// retry
				taskLogger.WithError(attemptErr).Errorf("socket failed, retrying...")

				connErr := transferConn.Reconnect()
				if connErr != nil {
					reportParallelTransferError(errChan, errors.Wrapf(connErr, "failed to reconnect"))
					return
				}

				if !transferConn.IsConnected() {
					reportParallelTransferError(errChan, errors.Errorf("connection is disconnected"))
					return
				}
			} else {
				// other errors
				reportParallelTransferError(errChan, attemptErr)
				return
			}
		}
	}

	for i, partition := range partitions {
		taskWaitGroup.Add(1)
		go downloadTask(i, transferConns[i], partition.offset, partition.length)
	}

	taskWaitGroup.Wait()

	if len(errChan) > 0 {
		_ = transferStatusLocal.CloseStatusFile()
		return <-errChan
	}

	err = transferStatusLocal.CloseStatusFile()
	if err != nil {
		return errors.Wrapf(err, "failed to close status file")
	}

	err = transferStatusLocal.DeleteStatusFile()
	if err != nil {
		return errors.Wrapf(err, "failed to delete status file")
	}

	return nil
}

// DownloadDataObjectParallelResumable downloads a data object at the iRODS path to the local path in parallel with support of transfer resume
// Partitions a file into n (taskNum) tasks and downloads in parallel
// TODO: Need to partition a file in small chunks so that different number of tasks can be used to continue downloading
func DownloadDataObjectParallelResumableWithConnections(conns []*connection.IRODSConnection, dataObject *types.IRODSDataObject, resource string, localPath string, keywords map[common.KeyWord]string, transferCallback common.TransferTrackerCallback) error {
	if len(conns) == 0 {
		return errors.Errorf("no connections provided")
	}

	logger := conns[0].GetLogger().WithFields(log.Fields{
		"irods_path": dataObject.Path,
		"resource":   resource,
		"local_path": localPath,
	})

	for _, conn := range conns {
		if conn == nil || !conn.IsConnected() {
			return errors.Errorf("connection is nil or disconnected")
		}
	}

	// use default resource when resource param is empty
	if len(resource) == 0 {
		account := conns[0].GetAccount()
		resource = account.DefaultResource
	}

	if dataObject.Size == 0 {
		// empty file
		// create an empty file
		f, err := os.Create(localPath)
		if err != nil {
			return errors.Wrapf(err, "failed to create file %q", localPath)
		}
		err = f.Close()
		if err != nil {
			return errors.Wrapf(err, "failed to close file %q", localPath)
		}
		return nil
	}

	// a small file runs in fewer tasks than there are connections, each moving
	// at least util.TransferTaskMinLength
	partitions := splitParallelTransfer(dataObject.Size, len(conns))
	transferConns := conns[:len(partitions)]
	numTasks := len(partitions)

	// create transfer status
	transferStatusLocal, err := GetOrNewDataObjectTransferStatusLocal(localPath, dataObject.Size, numTasks)
	if err != nil {
		return errors.Wrapf(err, "failed to read transfer status file for %q", localPath)
	}

	logger.Debug("downloading data object in parallel")

	err = transferStatusLocal.CreateStatusFile()
	if err != nil {
		return errors.Wrapf(err, "failed to create transfer status file for %q", localPath)
	}

	err = transferStatusLocal.WriteHeader()
	if err != nil {
		transferStatusLocal.CloseStatusFile() //nolint
		return errors.Wrapf(err, "failed to write transfer status file header for %q", localPath)
	}

	// create an empty file
	f, err := os.OpenFile(localPath, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		return errors.Wrapf(err, "failed to create file %q", localPath)
	}
	err = f.Close()
	if err != nil {
		return errors.Wrapf(err, "failed to close file %q", localPath)
	}

	errChan := make(chan error, 1)
	taskWaitGroup := sync.WaitGroup{}

	currentBytesDownloaded := make([]int64, numTasks)
	bytesDownloaded := make([]int64, numTasks)
	totalBytesDownloaded := int64(0)
	if transferCallback != nil {
		transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
	}

	downloadTask := func(taskID int, transferConn *connection.IRODSConnection, taskOffset int64, taskLength int64) {
		taskLogger := logger.WithFields(log.Fields{
			"task_id":     taskID,
			"task_offset": taskOffset,
			"task_length": taskLength,
		})

		taskLogger.Debug("downloading data object partition")

		atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
		atomic.StoreInt64(&bytesDownloaded[taskID], 0)

		defer taskWaitGroup.Done()

		f, openErr := os.OpenFile(localPath, os.O_WRONLY, 0)
		if openErr != nil {
			reportParallelTransferError(errChan, errors.Wrapf(openErr, "failed to open file %q", localPath))
			return
		}
		defer func() {
			_ = f.Close()
		}()

		// find last failure point
		transferStatus := transferStatusLocal.GetStatus()
		lastOffset := int64(taskOffset)
		if transferStatus != nil {
			if transferStatusEntry, ok := transferStatus.StatusMap[taskOffset]; ok {
				lastOffset = transferStatusEntry.StartOffset + transferStatusEntry.CompletedLength
			}
		}

		calcProgress := func() {
			newTotal := int64(0)
			for i := 0; i < numTasks; i++ {
				newTotal += atomic.LoadInt64(&currentBytesDownloaded[i])
				newTotal += atomic.LoadInt64(&bytesDownloaded[i])
			}

			atomic.StoreInt64(&totalBytesDownloaded, newTotal)
		}

		blockReadCallback := func(taskName string, processed int64, total int64) {
			if processed > 0 {
				atomic.StoreInt64(&currentBytesDownloaded[taskID], processed)
				calcProgress()

				if transferCallback != nil {
					transferCallback("download", atomic.LoadInt64(&totalBytesDownloaded), dataObject.Size)
				}
			}
		}

		if lastOffset-taskOffset > 0 {
			atomic.AddInt64(&bytesDownloaded[taskID], lastOffset-taskOffset)
			calcProgress()
		}

		taskRemain := taskLength - (lastOffset - taskOffset)

		// write blocks to the local file in background, so that reading the next block from
		// the network overlaps with writing the current one to disk.
		// the transfer status is updated from the writer, after the block lands on disk, so that
		// a checkpoint never points past the data that was actually written
		blockWriter := newParallelDownloadWriter(f, localPath, parallelDownloadWriteBufferDepth, common.ReadWriteBufferSize, func(offset int64, length int) {
			// write status
			transferStatusEntry := &DataObjectTransferStatusEntry{
				StartOffset:     taskOffset,
				Length:          taskLength,
				CompletedLength: (offset - taskOffset) + int64(length),
			}
			transferStatusLocal.WriteStatus(transferStatusEntry) //nolint
		})
		defer func() {
			_ = blockWriter.Close()
		}()

		attempt := func(attemptConn *connection.IRODSConnection) error {
			attemptHandle, _, openErr := OpenDataObject(attemptConn, dataObject.Path, resource, "r", keywords)
			if openErr != nil {
				return openErr
			}

			defer func() {
				if !attemptConn.IsSocketFailed() && attemptConn.IsConnected() {
					_ = CloseDataObject(attemptConn, attemptHandle)
				}
			}()

			// seek to last offset
			if lastOffset > 0 {
				taskLogger.Debugf("resuming downloading data object partition, last offset %d", lastOffset)

				newOffset, seekErr := SeekDataObject(attemptConn, attemptHandle, lastOffset, types.SeekSet)
				if seekErr != nil {
					return errors.Wrapf(seekErr, "failed to seek data object %q to offset %d", dataObject.Path, lastOffset)
				}

				// the local file needs no seek, every block is written with WriteAt
				if newOffset != lastOffset {
					return errors.Errorf("failed to seek data object %q to target offset %d, new offset %d", dataObject.Path, lastOffset, newOffset)
				}
			}

			// copy
			for taskRemain > 0 {
				bufferLen := common.ReadWriteBufferSize
				if taskRemain < int64(bufferLen) {
					bufferLen = int(taskRemain)
				}

				buffer, bufferErr := blockWriter.GetBuffer()
				if bufferErr != nil {
					return bufferErr
				}

				bytesRead, attemptReadErr := ReadDataObjectWithTrackerCallBack(attemptConn, attemptHandle, buffer[:bufferLen], blockReadCallback)
				if bytesRead > 0 {
					attemptWriteErr := blockWriter.Write(buffer, taskOffset+(taskLength-taskRemain), bytesRead)
					if attemptWriteErr != nil {
						return attemptWriteErr
					}

					atomic.StoreInt64(&currentBytesDownloaded[taskID], 0)
					atomic.AddInt64(&bytesDownloaded[taskID], int64(bytesRead))

					calcProgress()

					taskRemain -= int64(bytesRead)
					lastOffset += int64(bytesRead)
				} else {
					blockWriter.ReleaseBuffer(buffer)
				}

				if attemptReadErr != nil {
					if attemptReadErr == io.EOF {
						return nil
					}

					return errors.Wrapf(attemptReadErr, "failed to read from data object %q", dataObject.Path)
				}

				if len(errChan) > 0 {
					// other tasks failed
					return errors.Errorf("stop running as other tasks failed")
				}
			}

			return nil
		}

		for {
			attemptErr := attempt(transferConn)

			// make sure every block handed to the writer is on disk before deciding whether to
			// retry, so that lastOffset matches what the local file actually holds
			flushErr := blockWriter.Flush()
			if flushErr != nil {
				reportParallelTransferError(errChan, flushErr)
				return
			}

			if attemptErr == nil {
				// done downloading
				return
			}

			if transferConn.IsSocketFailed() {
				// retry
				taskLogger.WithError(attemptErr).Errorf("socket failed, retrying...")

				connErr := transferConn.Reconnect()
				if connErr != nil {
					reportParallelTransferError(errChan, errors.Wrapf(connErr, "failed to reconnect"))
					return
				}

				if !transferConn.IsConnected() {
					reportParallelTransferError(errChan, errors.Errorf("connection is disconnected"))
					return
				}
			} else {
				// other errors
				reportParallelTransferError(errChan, attemptErr)
				return
			}
		}
	}

	for i, partition := range partitions {
		taskWaitGroup.Add(1)
		go downloadTask(i, transferConns[i], partition.offset, partition.length)
	}

	taskWaitGroup.Wait()

	if len(errChan) > 0 {
		_ = transferStatusLocal.CloseStatusFile()
		return <-errChan
	}

	err = transferStatusLocal.CloseStatusFile()
	if err != nil {
		return errors.Wrapf(err, "failed to close status file")
	}

	err = transferStatusLocal.DeleteStatusFile()
	if err != nil {
		return errors.Wrapf(err, "failed to delete status file")
	}

	return nil
}
