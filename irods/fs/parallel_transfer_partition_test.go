package fs

import (
	"reflect"
	"testing"

	"github.com/cyverse/go-irodsclient/irods/util"
)

func TestSplitParallelTransfer(t *testing.T) {
	// every task moves at least 32MB
	min := util.TransferTaskMinLength
	tests := []struct {
		length   int64
		numTasks int
		want     []parallelTransferPartition
	}{
		// the tasks past the end used to seek past it and fail
		{2, 4, []parallelTransferPartition{{0, 2}}},
		{1, 4, []parallelTransferPartition{{0, 1}}},
		{5, 4, []parallelTransferPartition{{0, 5}}},
		// data short of the least a task moves goes in one task
		{min - 1, 4, []parallelTransferPartition{{0, min - 1}}},
		{2*min - 1, 4, []parallelTransferPartition{{0, 2*min - 1}}},
		// fewer tasks than asked for, each moving at least the least
		{2 * min, 4, []parallelTransferPartition{{0, min}, {min, min}}},
		{5 * min / 2, 4, []parallelTransferPartition{{0, 5 * min / 4}, {5 * min / 4, 5 * min / 4}}},
		// three tasks would leave the last one 1 byte short
		{3*min + 1, 3, []parallelTransferPartition{{0, 3*min/2 + 1}, {3*min/2 + 1, 3 * min / 2}}},
		// splits that always gave every task enough are unchanged
		{8 * min, 4, []parallelTransferPartition{{0, 2 * min}, {2 * min, 2 * min}, {4 * min, 2 * min}, {6 * min, 2 * min}}},
		{8 * min, 1, []parallelTransferPartition{{0, 8 * min}}},
		{7, 0, []parallelTransferPartition{{0, 7}}},
		{0, 4, nil},
	}

	for _, test := range tests {
		got := splitParallelTransfer(test.length, test.numTasks)
		if !reflect.DeepEqual(got, test.want) {
			t.Errorf("splitParallelTransfer(%d, %d) = %v, want %v", test.length, test.numTasks, got, test.want)
		}
	}
}

// earlierSplit is the split parallel transfers used before tasks had a least
// length, which started tasks past the end of short data.
func earlierSplit(length int64, numTasks int) []parallelTransferPartition {
	lengthPerTask := splitLengthPerTask(length, numTasks)
	partitions := []parallelTransferPartition{}
	offset := int64(0)
	for i := 0; i < numTasks; i++ {
		taskLength := lengthPerTask
		if i == numTasks-1 {
			taskLength = length - offset
		}
		partitions = append(partitions, parallelTransferPartition{offset, taskLength})
		offset += taskLength
	}
	return partitions
}

// Every split covers the whole length with partitions of at least the least a
// task moves, uses no more tasks than given, and is the earlier split whenever
// that one already gave every task enough.
func TestSplitParallelTransferGivesEveryTaskTheLeastLength(t *testing.T) {
	minLength := util.TransferTaskMinLength
	lengths := []int64{1, 2, 3, 5, 1000}
	for multiple := int64(1); multiple <= 80; multiple++ {
		for _, delta := range []int64{-17, -1, 0, 1, 17, minLength / 3} {
			lengths = append(lengths, multiple*minLength+delta)
		}
	}

	for _, length := range lengths {
		for numTasks := 1; numTasks <= 20; numTasks++ {
			partitions := splitParallelTransfer(length, numTasks)
			if len(partitions) == 0 || len(partitions) > numTasks {
				t.Fatalf("splitParallelTransfer(%d, %d) made %d partitions", length, numTasks, len(partitions))
			}

			next := int64(0)
			for i, partition := range partitions {
				if partition.offset != next || partition.length <= 0 {
					t.Fatalf("splitParallelTransfer(%d, %d) partition %d is %v: %v", length, numTasks, i, partition, partitions)
				}
				if len(partitions) > 1 && partition.length < minLength {
					t.Fatalf("splitParallelTransfer(%d, %d) partition %d moves %d bytes: %v", length, numTasks, i, partition.length, partitions)
				}
				next = partition.offset + partition.length
			}
			if next != length {
				t.Fatalf("splitParallelTransfer(%d, %d) covers %d bytes: %v", length, numTasks, next, partitions)
			}

			earlier := earlierSplit(length, numTasks)
			earlierGaveEnough := true
			for _, partition := range earlier {
				if partition.length < minLength {
					earlierGaveEnough = false
				}
			}
			if earlierGaveEnough && !reflect.DeepEqual(partitions, earlier) {
				t.Fatalf("splitParallelTransfer(%d, %d) = %v, the earlier split was %v", length, numTasks, partitions, earlier)
			}
		}
	}
}
