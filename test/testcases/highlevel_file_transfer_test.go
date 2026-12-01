package testcases

import (
	"bytes"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/cyverse/go-irodsclient/fs"
	"github.com/stretchr/testify/assert"
)

func getHighlevelFileTransferTest() Test {
	return Test{
		Name: "Highlevel_FileTransfer",
		Func: highlevelFileTransferTest,
	}
}

// file sizes up to common.MaxSizeForSingleBufferTransfer (32MB) are uploaded in a single buffer,
// larger ones are uploaded through the regular transfer
var highlevelFileTransferTestFileSizes = []int64{
	0,
	16 * 1024 * 1024,  // 16MB
	32 * 1024 * 1024,  // 32MB
	100 * 1024 * 1024, // 100MB
	200 * 1024 * 1024, // 200MB
	300 * 1024 * 1024, // 300MB
}

// same as highlevelFileTransferTestFileSizes, but in multiples of 1000
var highlevelFileTransferTest1000sFileSizes = []int64{
	0,
	16 * 1000 * 1000,  // 16MB
	32 * 1000 * 1000,  // 32MB
	100 * 1000 * 1000, // 100MB
	200 * 1000 * 1000, // 200MB
	300 * 1000 * 1000, // 300MB
}

func highlevelFileTransferTest(t *testing.T, test *Test) {
	t.Run("UploadAndDownload", testUploadAndDownload)
	t.Run("UploadAndDownloadOverwrite", testUploadAndDownloadOverwrite)
	t.Run("UploadAndDownloadParallel", testUploadAndDownloadParallel)
	t.Run("UploadAndDownloadParallelOverwrite", testUploadAndDownloadParallelOverwrite)
	t.Run("UploadAndDownloadParallelSmallFiles", testUploadAndDownloadParallelSmallFiles)
	t.Run("UploadAndDownloadRedirectToResource", testUploadAndDownloadRedirectToResource)
	t.Run("UploadAndDownloadRedirectToResourceOverwrite", testUploadAndDownloadRedirectToResourceOverwrite)
	t.Run("UploadAndDownload1000sRedirectToResource", testUploadAndDownload1000sRedirectToResource)
	t.Run("DownloadWithCallback", testDownloadWithCallback)
	t.Run("DownloadWithCallbackParallel", testDownloadWithCallbackParallel)
	t.Run("DownloadBlocksWithCallbackParallel", testDownloadBlocksWithCallbackParallel)
}

func testUploadAndDownload(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	for i, fileSize := range highlevelFileTransferTestFileSizes {
		// gen large file
		filename := fmt.Sprintf("test_large_file_%d.bin", i)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename

		_, err = filesystem.UploadFile(localPath, irodsPath, "", false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		newLocalPath := t.TempDir() + fmt.Sprintf("/new_test_large_file_%d.bin", i)
		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFile(irodsPath, "", newLocalPath, compareChecksum, nil)
		FailError(t, err)

		st, err := os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "downloaded file size should match original file size")

		// remove new local file
		err = os.Remove(newLocalPath)
		FailError(t, err)

		// remove irods file
		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

func testUploadAndDownloadOverwrite(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	filename := "test_large_file.bin"
	newLocalPath := t.TempDir() + "/new_test_large_file.bin"
	irodsPath := homeDir + "/" + filename

	for _, fileSize := range highlevelFileTransferTestFileSizes {
		// gen large file
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFile(localPath, irodsPath, "", false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFile(irodsPath, "", newLocalPath, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())
	}

	for i := len(highlevelFileTransferTestFileSizes) - 2; i >= 0; i-- {
		// gen large file
		fileSize := highlevelFileTransferTestFileSizes[i] // 200, 100, 32, 16, 0 MB (300MB was uploaded last above)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFile(localPath, irodsPath, "", false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFile(irodsPath, "", newLocalPath, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())
	}

	// remove new local file
	err = os.Remove(newLocalPath)
	FailError(t, err)

	// remove irods file
	err = filesystem.RemoveFile(irodsPath, true)
	FailError(t, err)
}

func testUploadAndDownloadParallel(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	for i, fileSize := range highlevelFileTransferTestFileSizes {
		// gen large file
		filename := fmt.Sprintf("test_large_file_%d.bin", i)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFileParallel(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		newLocalPath := t.TempDir() + fmt.Sprintf("/new_test_large_file_%d.bin", i)
		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileParallel(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())

		// remove new local file
		err = os.Remove(newLocalPath)
		FailError(t, err)

		// remove irods file
		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

// A file of a few bytes split over more tasks than it has bytes left the
// trailing tasks to start past its end, where seeking to their offset failed.
// Every task now moves at least 32MB, so files short of that run in one task
// and a file of a little over 96MB in three.
func testUploadAndDownloadParallelSmallFiles(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	const taskNum = 4
	for _, fileSize := range []int{1, 2, 3, 5, 7, 13, 96*1024*1024 + 1} {
		filename := fmt.Sprintf("test_small_file_%d.bin", fileSize)
		content := make([]byte, fileSize)
		for i := range content {
			content[i] = byte('a' + i%26)
		}
		localPath := t.TempDir() + "/" + filename
		err = os.WriteFile(localPath, content, 0644)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename
		_, err = filesystem.UploadFileParallel(localPath, irodsPath, "", taskNum, false, false, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, int64(fileSize), entry.Size, "stat size should match source file size")

		downloads := map[string]func(string) error{
			"parallel": func(newLocalPath string) error {
				_, err := filesystem.DownloadFileParallel(irodsPath, "", newLocalPath, taskNum, false, nil)
				return err
			},
			"parallel resumable": func(newLocalPath string) error {
				_, err := filesystem.DownloadFileParallelResumable(irodsPath, "", newLocalPath, taskNum, false, nil)
				return err
			},
			"parallel with callback": func(newLocalPath string) error {
				f, err := os.Create(newLocalPath)
				if err != nil {
					return err
				}
				defer f.Close()

				var mutex sync.Mutex
				_, err = filesystem.DownloadFileParallelWithCallback(irodsPath, "", 1024*1024, 8, func(data []byte, offset int64) error {
					mutex.Lock()
					defer mutex.Unlock()
					_, writeErr := f.WriteAt(data, offset)
					return writeErr
				}, taskNum, nil)
				return err
			},
		}
		for name, download := range downloads {
			newLocalPath := t.TempDir() + "/new_" + filename
			err = download(newLocalPath)
			FailError(t, err)

			downloaded, err := os.ReadFile(newLocalPath)
			FailError(t, err)
			assert.True(t, bytes.Equal(content, downloaded), "%s download of a %d byte file should match the uploaded content, got %d bytes", name, fileSize, len(downloaded))
		}

		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

func testUploadAndDownloadParallelOverwrite(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	filename := "test_large_file.bin"
	newLocalPath := t.TempDir() + "/new_test_large_file.bin"
	irodsPath := homeDir + "/" + filename

	for _, fileSize := range highlevelFileTransferTestFileSizes {
		// gen large file
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFileParallel(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileParallel(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())
	}

	for i := len(highlevelFileTransferTestFileSizes) - 2; i >= 0; i-- {
		// gen large file
		fileSize := highlevelFileTransferTestFileSizes[i] // 200, 100, 32, 16, 0 MB (300MB was uploaded last above)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFileParallel(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileParallel(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())
	}

	// remove new local file
	err = os.Remove(newLocalPath)
	FailError(t, err)

	// remove irods file
	err = filesystem.RemoveFile(irodsPath, true)
	FailError(t, err)
}

func testUploadAndDownloadRedirectToResource(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	for i, fileSize := range highlevelFileTransferTestFileSizes {
		// gen large file
		filename := fmt.Sprintf("test_large_file_%d.bin", i)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename

		_, err = filesystem.UploadFileRedirectToResource(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		newLocalPath := t.TempDir() + fmt.Sprintf("/new_test_large_file_%d.bin", i)
		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileRedirectToResource(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err := os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "downloaded file size should match original file size")

		// remove new local file
		err = os.Remove(newLocalPath)
		FailError(t, err)

		// remove irods file
		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

func testUploadAndDownloadRedirectToResourceOverwrite(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	filename := "test_large_file.bin"
	newLocalPath := t.TempDir() + "/new_test_large_file.bin"
	irodsPath := homeDir + "/" + filename

	for _, fileSize := range highlevelFileTransferTestFileSizes {
		// gen large file
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFileRedirectToResource(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileRedirectToResource(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())
	}

	for i := len(highlevelFileTransferTestFileSizes) - 2; i >= 0; i-- {
		// gen large file
		fileSize := highlevelFileTransferTestFileSizes[i] // 200, 100, 32, 16, 0 MB (300MB was uploaded last above)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		st, err := os.Stat(localPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "created local test file size should match the expected file size")

		_, err = filesystem.UploadFileRedirectToResource(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileRedirectToResource(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err = os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size())
	}

	// remove new local file
	err = os.Remove(newLocalPath)
	FailError(t, err)

	// remove irods file
	err = filesystem.RemoveFile(irodsPath, true)
	FailError(t, err)
}

func testUploadAndDownload1000sRedirectToResource(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()
	serverInfo := server.GetInfo()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	for i, fileSize := range highlevelFileTransferTest1000sFileSizes {
		// gen large file
		filename := fmt.Sprintf("test_large_file_%d.bin", i)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename

		_, err = filesystem.UploadFileRedirectToResource(localPath, irodsPath, "", 0, false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		newLocalPath := t.TempDir() + fmt.Sprintf("/new_test_large_file_%d.bin", i)
		// turn compareChecksum off, not generated synchronously in v4.2.8
		compareChecksum := true
		if serverInfo.Version == "4.2.8" {
			compareChecksum = false
		}
		_, err = filesystem.DownloadFileRedirectToResource(irodsPath, "", newLocalPath, 0, compareChecksum, nil)
		FailError(t, err)

		st, err := os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "downloaded file size should match original file size")

		// remove new local file
		err = os.Remove(newLocalPath)
		FailError(t, err)

		// remove irods file
		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

func testDownloadWithCallback(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	for i, fileSize := range highlevelFileTransferTestFileSizes {
		// gen file
		filename := fmt.Sprintf("test_callback_file_%d.bin", i)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename

		_, err = filesystem.UploadFile(localPath, irodsPath, "", false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// download with callback
		newLocalPath := t.TempDir() + fmt.Sprintf("/new_test_callback_file_%d.bin", i)
		f, err := os.Create(newLocalPath)
		FailError(t, err)

		var mu sync.Mutex

		blockSize := 1 * 1024 * 1024 // 1MB
		numBuffers := 4

		blockReadyCallback := func(data []byte, offset int64) error {
			mu.Lock()
			defer mu.Unlock()

			_, writeErr := f.WriteAt(data, offset)
			return writeErr
		}

		_, err = filesystem.DownloadFileWithCallback(irodsPath, "", blockSize, numBuffers, blockReadyCallback, nil)
		FailError(t, err)

		err = f.Close()
		FailError(t, err)

		st, err := os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "downloaded file size should match original file size")

		// remove new local file
		err = os.Remove(newLocalPath)
		FailError(t, err)

		// remove irods file
		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

func testDownloadWithCallbackParallel(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	for i, fileSize := range highlevelFileTransferTestFileSizes {
		// gen file
		filename := fmt.Sprintf("test_callback_parallel_file_%d.bin", i)
		localPath, err := CreateLocalTestFile(t, filename, fileSize)
		FailError(t, err)

		irodsPath := homeDir + "/" + filename

		_, err = filesystem.UploadFile(localPath, irodsPath, "", false, true, nil)
		FailError(t, err)

		entry, err := filesystem.Stat(irodsPath)
		FailError(t, err)
		assert.Equal(t, filename, entry.Name, "stat name should match uploaded filename")
		assert.Equal(t, fileSize, entry.Size, "stat size should match source file size")
		assert.Equal(t, fs.FileEntry, entry.Type, "stat type should indicate file entry")

		// remove local file
		err = os.Remove(localPath)
		FailError(t, err)

		// download with callback parallel
		newLocalPath := t.TempDir() + fmt.Sprintf("/new_test_callback_parallel_file_%d.bin", i)
		f, err := os.Create(newLocalPath)
		FailError(t, err)

		var mu sync.Mutex

		blockSize := 1 * 1024 * 1024 // 1MB
		numBuffers := 8

		blockReadyCallback := func(data []byte, offset int64) error {
			mu.Lock()
			defer mu.Unlock()

			_, writeErr := f.WriteAt(data, offset)
			return writeErr
		}

		_, err = filesystem.DownloadFileParallelWithCallback(irodsPath, "", blockSize, numBuffers, blockReadyCallback, 0, nil)
		FailError(t, err)

		err = f.Close()
		FailError(t, err)

		st, err := os.Stat(newLocalPath)
		FailError(t, err)
		assert.Equal(t, fileSize, st.Size(), "downloaded file size should match original file size")

		// remove new local file
		err = os.Remove(newLocalPath)
		FailError(t, err)

		// remove irods file
		err = filesystem.RemoveFile(irodsPath, true)
		FailError(t, err)
	}
}

func testDownloadBlocksWithCallbackParallel(t *testing.T) {
	test := GetCurrentTest()
	server := test.GetCurrentServer()

	filesystem, err := server.GetFileSystem()
	FailError(t, err)
	defer filesystem.Release()

	homeDir, err := test.GetTestHomeDir()
	FailError(t, err)

	blockSize := 1 * 1024 * 1024 // 1MB
	numBuffers := 0              // two per task
	totalBlocks := int64(11)

	// every block is filled with its own block id, and the last one is partial
	fileSize := (totalBlocks-1)*int64(blockSize) + int64(blockSize)/2
	data := make([]byte, fileSize)
	for i := range data {
		data[i] = byte(int64(i) / int64(blockSize))
	}

	filename := "test_callback_blocks_parallel_file.bin"
	localPath := t.TempDir() + "/" + filename
	err = os.WriteFile(localPath, data, 0o644)
	FailError(t, err)

	irodsPath := homeDir + "/" + filename

	_, err = filesystem.UploadFile(localPath, irodsPath, "", false, true, nil)
	FailError(t, err)

	startBlock := int64(2)

	// skip every block whose id is a multiple of 3
	skipBlockCallback := func(blockID int64) bool {
		return blockID%3 == 0
	}

	var mu sync.Mutex
	received := map[int64][]byte{}

	blockReadyCallback := func(blockData []byte, offset int64) error {
		mu.Lock()
		defer mu.Unlock()

		received[offset/int64(blockSize)] = append([]byte{}, blockData...)
		return nil
	}

	var lastProgress int64
	transferCallback := func(taskName string, processed int64, total int64) {
		mu.Lock()
		defer mu.Unlock()

		if processed > lastProgress {
			lastProgress = processed
		}
	}

	_, err = filesystem.DownloadFileBlocksParallelWithCallback(irodsPath, "", blockSize, numBuffers, startBlock, skipBlockCallback, blockReadyCallback, 3, transferCallback)
	FailError(t, err)

	expectedBlocks := []int64{}
	for blockID := startBlock; blockID < totalBlocks; blockID++ {
		if !skipBlockCallback(blockID) {
			expectedBlocks = append(expectedBlocks, blockID)
		}
	}

	assert.Equal(t, len(expectedBlocks), len(received), "only blocks from the start block that are not skipped should be delivered")
	for _, blockID := range expectedBlocks {
		blockStart := blockID * int64(blockSize)
		blockEnd := min(blockStart+int64(blockSize), fileSize)
		assert.Equal(t, data[blockStart:blockEnd], received[blockID], "block %d should match its offset in the source file", blockID)
	}

	// skipped blocks count as transferred, so the progress reaches the rest of the file
	assert.Equal(t, fileSize-startBlock*int64(blockSize), lastProgress, "progress should cover every block from the start block")

	// a start block past the last block downloads nothing
	received = map[int64][]byte{}
	_, err = filesystem.DownloadFileBlocksParallelWithCallback(irodsPath, "", blockSize, numBuffers, totalBlocks, nil, blockReadyCallback, 3, nil)
	FailError(t, err)
	assert.Empty(t, received, "no block should be delivered past the last block")

	// remove irods file
	err = filesystem.RemoveFile(irodsPath, true)
	FailError(t, err)
}
