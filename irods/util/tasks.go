package util

const (
	// TransferTaskMinLength is a minimum data length of a task for parallel data transfer,
	// whatever number of tasks the caller asks for
	TransferTaskMinLength int64 = 32 * 1024 * 1024 // 32MB
	// TransferTaskMaxNum is a maximum number of tasks for parallel data transfer
	TransferTaskMaxNum int = 16
	// TransferBlockSize is a block size of a task
	TransferBlockSize int64 = 1024 * 1024 // 1MB
)

// GetNumTasksForParallelTransfer returns the number transfer tasks to be used,
// as many as give every task at least TransferTaskMinLength, up to
// TransferTaskMaxNum
func GetNumTasksForParallelTransfer(dataObjectLength int64) int {
	numTasks := GetMaxNumTasksForParallelTransfer(dataObjectLength)
	if numTasks > TransferTaskMaxNum {
		// too many tasks
		return TransferTaskMaxNum
	}

	return numTasks
}

// GetMaxNumTasksForParallelTransfer returns the most tasks a parallel transfer
// of dataObjectLength bytes runs in, so that every task moves at least
// TransferTaskMinLength. Data shorter than that runs in one task.
func GetMaxNumTasksForParallelTransfer(dataObjectLength int64) int {
	numTasks := dataObjectLength / TransferTaskMinLength
	if numTasks < 1 {
		return 1
	}
	return int(numTasks)
}

// GetBlockSizeForParallelTransfer returns the block size
func GetBlockSizeForParallelTransfer(dataObjectLength int64) int64 {
	return TransferBlockSize
}
