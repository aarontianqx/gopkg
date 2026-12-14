package gormlog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"time"

	"github.com/aarontianqx/gopkg/common"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	maxLogSQLRunes     = 2000
	sqlTruncatedMarker = "...(truncated)"
)

// Logger implements gorm's logger.Interface.
//
// Core logic: Utilizes a prefix-based stack trace filtering mechanism to automatically skip
// GORM internal calls and the current logger wrapper layer. This accurately captures the
// business code location triggering the DB operation and generates slog records with the
// correct source file and line number.
type Logger struct {
	SlowThreshold         time.Duration
	SkipErrRecordNotFound bool
	SkipErrDuplicatedKey  bool
	TraceSQL              bool
	// CallerSkipPrefixes lists additional file path substrings to skip when resolving the
	// log caller, such as gorm-gen generated query directories (e.g. "internal/data/query").
	CallerSkipPrefixes []string
}

// Ensure Logger implements the gorm logger interface
var _ logger.Interface = (*Logger)(nil)

// defaultCallerSkipPrefixes skips gorm framework code and this logger wrapper itself.
var defaultCallerSkipPrefixes = []string{
	"gorm.io/",
}

func init() {
	_, file, _, ok := runtime.Caller(0)
	if ok {
		defaultCallerSkipPrefixes = append(defaultCallerSkipPrefixes, file)
	}
}

func (l *Logger) callerSkipPrefixes() []string {
	if len(l.CallerSkipPrefixes) == 0 {
		return defaultCallerSkipPrefixes
	}
	prefixes := make([]string, 0, len(defaultCallerSkipPrefixes)+len(l.CallerSkipPrefixes))
	prefixes = append(prefixes, defaultCallerSkipPrefixes...)
	prefixes = append(prefixes, l.CallerSkipPrefixes...)
	return prefixes
}

// logWithCaller retrieves the actual PC address, wraps it in an slog.Record,
// and directly dispatches it.
func (l *Logger) logWithCaller(ctx context.Context, level slog.Level, msg string, attrs ...any) {
	if !common.LoggerCtx(ctx).Enabled(ctx, level) {
		return
	}
	// skip = 3: runtime.Callers -> common.CallerPC -> logWithCaller -> Info/Warn/Error/Trace
	pc := common.CallerPC(l.callerSkipPrefixes(), 3)
	common.LogWithPC(ctx, pc, level, msg, attrs...)
}

// LogMode log mode
func (l *Logger) LogMode(level logger.LogLevel) logger.Interface {
	return l
}

// Info print info
func (l *Logger) Info(ctx context.Context, msg string, data ...interface{}) {
	l.logWithCaller(ctx, slog.LevelInfo, fmt.Sprintf(msg, data...))
}

// Warn print warn messages
func (l *Logger) Warn(ctx context.Context, msg string, data ...interface{}) {
	l.logWithCaller(ctx, slog.LevelWarn, fmt.Sprintf(msg, data...))
}

// Error print error messages
func (l *Logger) Error(ctx context.Context, msg string, data ...interface{}) {
	l.logWithCaller(ctx, slog.LevelError, fmt.Sprintf(msg, data...))
}

// Trace print sql message
func (l *Logger) Trace(ctx context.Context, begin time.Time, fc func() (sql string, rowsAffected int64), err error) {
	elapsed := time.Since(begin)
	elapsedMs := float64(elapsed) / float64(time.Millisecond)
	sql, rows := fc()
	sql = truncateSQL(sql)

	switch {
	case err != nil &&
		(!errors.Is(err, gorm.ErrRecordNotFound) || !l.SkipErrRecordNotFound) &&
		(!errors.Is(err, gorm.ErrDuplicatedKey) || !l.SkipErrDuplicatedKey) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded):
		l.logWithCaller(ctx, slog.LevelError, "gorm trace", "err", err, "elapsed_ms", elapsedMs, "rows", rows, "sql", sql)
	case elapsed > l.SlowThreshold && l.SlowThreshold != 0:
		l.logWithCaller(ctx, slog.LevelWarn, "gorm slow query", "elapsed_ms", elapsedMs, "threshold", l.SlowThreshold, "rows", rows, "sql", sql)
	case l.TraceSQL:
		l.logWithCaller(ctx, slog.LevelDebug, "gorm trace", "elapsed_ms", elapsedMs, "rows", rows, "sql", sql)
	}
}

// truncateSQL caps the logged SQL on a rune boundary so oversized statements
// do not get cut mid-line by the log collector and break JSON parsing.
func truncateSQL(sql string) string {
	runes := 0
	for i := range sql {
		if runes == maxLogSQLRunes {
			return sql[:i] + sqlTruncatedMarker
		}
		runes++
	}
	return sql
}
