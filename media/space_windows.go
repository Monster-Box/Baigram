//go:build windows

package media

import "golang.org/x/sys/windows"

func NewLocalSpaceGuard(dir string, minFreeBytes int64) (SpaceGuard, error) {
	return &localSpaceGuard{dir: dir, minFree: minFreeBytes}, nil
}

func (g *localSpaceGuard) Allow(additional int64) (bool, error) {
	path, err := windows.UTF16PtrFromString(g.dir)
	if err != nil {
		return false, err
	}
	var available, total, freeTotal uint64
	if err := windows.GetDiskFreeSpaceEx(path, &available, &total, &freeTotal); err != nil {
		return false, err
	}
	return int64(available) >= additional+g.minFree, nil
}
