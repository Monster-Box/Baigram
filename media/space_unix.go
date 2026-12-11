//go:build !windows

package media

import "golang.org/x/sys/unix"

func NewLocalSpaceGuard(dir string, minFreeBytes int64) (SpaceGuard, error) {
	return &localSpaceGuard{dir: dir, minFree: minFreeBytes}, nil
}

func (g *localSpaceGuard) Allow(additional int64) (bool, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(g.dir, &st); err != nil {
		return false, err
	}
	free := int64(st.Bavail) * int64(st.Bsize)
	return free >= additional+g.minFree, nil
}
