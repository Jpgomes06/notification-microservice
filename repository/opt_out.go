package repository

import (
	"context"
	"math/rand/v2"
)

type RandomOptOutChecker struct{}

func (RandomOptOutChecker) IsOptedOut(_ context.Context, userID string) (bool, error) {
	return rand.IntN(2) == 1, nil
}
