package badger

import (
	"os"

	"golang.org/x/sys/unix"
)

// readAround starts reading the readAroundSize bytes around offset into the page cache, as a page fault
// in a memory map would: what was written at about the same time is often read at about the same time.
// It's only a hint, so its error doesn't matter.
func readAround(f *os.File, offset int64) {
	_ = unix.Fadvise(int(f.Fd()), offset&^(readAroundSize-1), readAroundSize, unix.FADV_WILLNEED)
}
