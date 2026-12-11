package media

import "errors"

var ErrStorageFull = errors.New("media: storage full")

type SpaceGuard interface {
	Allow(additional int64) (bool, error)
}

type localSpaceGuard struct {
	dir     string
	minFree int64
}

func (s *Store) SetSpaceGuard(guard SpaceGuard) {
	s.guard = guard
}

func (s *Store) checkSpace(additional int64) error {
	if s.guard == nil || additional <= 0 {
		return nil
	}
	allowed, err := s.guard.Allow(additional)
	if err != nil {
		return nil
	}
	if !allowed {
		return ErrStorageFull
	}
	return nil
}
