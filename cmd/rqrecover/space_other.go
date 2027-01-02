//go:build !linux && !darwin && !freebsd && !dragonfly && !windows

package main

import "errors"

func availableSpace(string) (uint64, error) {
	return 0, errors.New("free space check unavailable on this platform")
}
