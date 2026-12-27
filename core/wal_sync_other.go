//go:build !linux

package vexd

import "os"

func syncData(f *os.File) error {
	return f.Sync()
}

func preallocateFile(f *os.File, size int64) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() >= size {
		return nil
	}
	return f.Truncate(size)
}

func syncDir(dir string) error {
	return nil
}
