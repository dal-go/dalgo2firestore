package dalgo2firestore

import (
	"context"
	"time"
)

// Debugf receives operation summaries with timing and outcome.
var Debugf func(ctx context.Context, format string, args ...interface{})

func debugStart() time.Time {
	if Debugf != nil {
		return time.Now()
	}
	return time.Time{}
}

func logOperation(ctx context.Context, operation string, started time.Time, success bool) {
	if Debugf != nil {
		Debugf(ctx, "%s completed in %v, success: %t", operation, time.Since(started), success)
	}
}

func logBatchOperation(ctx context.Context, operation string, count int, started time.Time, success bool) {
	if Debugf != nil {
		Debugf(ctx, "%s(count=%d) completed in %v, success: %t", operation, count, time.Since(started), success)
	}
}
