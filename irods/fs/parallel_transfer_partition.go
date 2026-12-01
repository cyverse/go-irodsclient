package fs

import (
	"github.com/cyverse/go-irodsclient/irods/util"
)

// parallelTransferPartition is the byte range one task of a parallel
// transfer moves.
type parallelTransferPartition struct {
	offset int64
	length int64
}

// splitParallelTransfer splits length bytes into at most numTasks
// partitions of at least util.TransferTaskMinLength each, data
// shorter than that going in one partition. Every partition but the last spans
// the same number of bytes, rounded up, the split parallel transfers have
// always used, so a transfer that already ran in as many tasks starts them at
// the same offsets, which a resumed download looks its progress up by.
//
// Fewer partitions than numTasks come back for data too short to give every
// task its share. Above all, no task starts at or past the end of the data,
// where the seek to its offset fails.
func splitParallelTransfer(length int64, numTasks int) []parallelTransferPartition {
	if length <= 0 {
		return nil
	}

	if maxTasks := util.GetMaxNumTasksForParallelTransfer(length); numTasks > maxTasks {
		numTasks = maxTasks
	}
	if numTasks < 1 {
		numTasks = 1
	}

	lengthPerTask := splitLengthPerTask(length, numTasks)
	// the last partition takes what the others leave, which rounding them up
	// can bring under util.TransferTaskMinLength
	for numTasks > 1 && length-int64(numTasks-1)*lengthPerTask < util.TransferTaskMinLength {
		numTasks--
		lengthPerTask = splitLengthPerTask(length, numTasks)
	}

	partitions := make([]parallelTransferPartition, 0, numTasks)
	for offset := int64(0); offset < length; offset += lengthPerTask {
		partitionLength := lengthPerTask
		if remain := length - offset; remain < partitionLength {
			partitionLength = remain
		}
		partitions = append(partitions, parallelTransferPartition{offset: offset, length: partitionLength})
	}
	return partitions
}

// splitLengthPerTask returns length over numTasks, rounded up.
func splitLengthPerTask(length int64, numTasks int) int64 {
	lengthPerTask := length / int64(numTasks)
	if length%int64(numTasks) > 0 {
		lengthPerTask++
	}
	return lengthPerTask
}
