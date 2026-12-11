//go:build !unix

package agents

import (
	"context"
	"errors"
)

func setupLock(context.Context, string) (func(), error) {
	return nil, errors.New("native runtime setup requires Linux")
}
