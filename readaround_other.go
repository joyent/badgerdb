//go:build !linux

package badger

import "os"

func readAround(*os.File, int64) {}
