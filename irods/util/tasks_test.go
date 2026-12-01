package util

import "testing"

func TestGetMaxNumTasksForParallelTransfer(t *testing.T) {
	tests := []struct {
		length int64
		want   int
	}{
		{0, 1},
		{1, 1},
		{TransferTaskMinLength - 1, 1},
		{TransferTaskMinLength, 1},
		{2*TransferTaskMinLength - 1, 1},
		{2 * TransferTaskMinLength, 2},
		{10*TransferTaskMinLength + 1, 10},
	}
	for _, test := range tests {
		if got := GetMaxNumTasksForParallelTransfer(test.length); got != test.want {
			t.Errorf("GetMaxNumTasksForParallelTransfer(%d) = %d, want %d", test.length, got, test.want)
		}
	}
}

func TestGetNumTasksForParallelTransfer(t *testing.T) {
	tests := []struct {
		length int64
		want   int
	}{
		{0, 1},
		{1, 1},
		{TransferTaskMinLength, 1},
		// two tasks would move less than TransferTaskMinLength each
		{TransferTaskMinLength + 1, 1},
		{2*TransferTaskMinLength - 1, 1},
		{2 * TransferTaskMinLength, 2},
		{100 * TransferTaskMinLength, TransferTaskMaxNum},
	}
	for _, test := range tests {
		if got := GetNumTasksForParallelTransfer(test.length); got != test.want {
			t.Errorf("GetNumTasksForParallelTransfer(%d) = %d, want %d", test.length, got, test.want)
		}
	}
}
