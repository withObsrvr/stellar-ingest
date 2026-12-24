package app

import (
	"context"

	"github.com/withObsrvr/stellar-ingest/internal/jobs"
)

type NativeRangeRequest = jobs.NativeRangeRequest

func ExtractNativeRange(ctx context.Context, req NativeRangeRequest) (*jobs.NativeRangeResult, error) {
	return jobs.BuildNativeRange(ctx, req)
}
