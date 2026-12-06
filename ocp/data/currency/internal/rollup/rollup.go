// Package rollup computes, for the in-memory currency stores, the points the
// DynamoDB stores serve from their per-interval rollups. It is only for the
// memory stores: the DynamoDB stores keep their own bucketing.
package rollup

import (
	"sort"
	"time"

	"github.com/code-payments/ocp-server/database/query"
)

// Points returns the points served for interval over [start, end], which the
// caller has already ordered so that start is not after end.
//
// Hour, day, week and month give one point per bucket whose start lies in
// [bucketStart(start), end]: the bucket's latest sample (its close), taken
// from every sample in the bucket, so a point may fall before start or after
// end. Raw, second and minute give every sample in [start, end]. Bounds are
// compared at nanosecond precision and are inclusive. samples must not share a
// time.
func Points[T any](samples []T, timeOf func(T) time.Time, interval query.Interval, start, end time.Time, ordering query.Ordering) []T {
	lo := bucketStart(start, interval).UnixNano()
	hi := end.UnixNano()

	closes := make(map[int64]T)
	for _, sample := range samples {
		ts := timeOf(sample)
		bucket := bucketStart(ts, interval).UnixNano()
		if bucket < lo || bucket > hi {
			continue
		}
		if cur, ok := closes[bucket]; !ok || timeOf(cur).UnixNano() < ts.UnixNano() {
			closes[bucket] = sample
		}
	}

	buckets := make([]int64, 0, len(closes))
	for bucket := range closes {
		buckets = append(buckets, bucket)
	}
	if ordering == query.Descending {
		sort.Slice(buckets, func(i, j int) bool { return buckets[i] > buckets[j] })
	} else {
		sort.Slice(buckets, func(i, j int) bool { return buckets[i] < buckets[j] })
	}

	points := make([]T, 0, len(buckets))
	for _, bucket := range buckets {
		points = append(points, closes[bucket])
	}
	return points
}

// bucketStart truncates t to the start of its bucket for interval, in UTC.
// Weeks start on Sunday. Raw, second and minute are not rolled up, so t is its
// own bucket.
func bucketStart(t time.Time, interval query.Interval) time.Time {
	t = t.UTC()
	switch interval {
	case query.IntervalHour:
		return t.Truncate(time.Hour)
	case query.IntervalDay:
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	case query.IntervalWeek:
		day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		return day.AddDate(0, 0, -int(day.Weekday())) // time.Weekday: Sunday=0
	case query.IntervalMonth:
		return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
	default: // raw, second, minute
		return t
	}
}
