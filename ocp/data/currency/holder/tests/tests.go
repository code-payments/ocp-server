// Package tests holds the shared conformance suite run against every
// holder.Store implementation.
package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/ocp-server/database/query"
	"github.com/code-payments/ocp-server/ocp/data/currency"
	"github.com/code-payments/ocp-server/ocp/data/currency/holder"
)

func RunStoreTests(t *testing.T, s holder.Store, teardown func()) {
	for _, tf := range []func(t *testing.T, s holder.Store){
		testHolderCountRoundTrip,
		testGetHolderCountsForDay,
		testGetHolderCountsInRange,
		testGetHolderCountsInRangeRollups,
		testLiveHolderCountRoundTrip,
		testGetAllLiveHolderCounts,
	} {
		tf(t, s)
		teardown()
	}
}

func testHolderCountRoundTrip(t *testing.T, s holder.Store) {
	now := time.Date(2021, 01, 29, 13, 0, 5, 0, time.UTC)
	mint := "mint"

	record, err := s.GetHolderCountAtTime(context.Background(), mint, now)
	assert.Nil(t, record)
	assert.Equal(t, currency.ErrNotFound, err)

	expected := &currency.HolderCountRecord{
		Mint:        mint,
		HolderCount: 42,
		Time:        now,
	}
	require.NoError(t, s.PutHistoricalHolderCount(context.Background(), expected))

	// Duplicate timestamp for the mint fails.
	assert.Equal(t, currency.ErrExists, s.PutHistoricalHolderCount(context.Background(), expected))

	actual, err := s.GetHolderCountAtTime(context.Background(), mint, now)
	require.NoError(t, err)
	assert.Equal(t, now.Unix(), actual.Time.Unix())
	assert.EqualValues(t, expected.HolderCount, actual.HolderCount)

	// A later time returns the most recent record at or before it.
	actual, err = s.GetHolderCountAtTime(context.Background(), mint, time.Date(2021, 01, 29, 14, 0, 5, 0, time.UTC))
	require.NoError(t, err)
	assert.Equal(t, now.Unix(), actual.Time.Unix())
	assert.EqualValues(t, expected.HolderCount, actual.HolderCount)

	// A later day still returns it (no same-day requirement).
	tomorrow := time.Date(2021, 01, 30, 0, 0, 0, 0, time.UTC)
	actual, err = s.GetHolderCountAtTime(context.Background(), mint, tomorrow)
	require.NoError(t, err)
	assert.Equal(t, now.Unix(), actual.Time.Unix())

	// A time before any record exists is not found.
	before := time.Date(2021, 01, 28, 0, 0, 0, 0, time.UTC)
	actual, err = s.GetHolderCountAtTime(context.Background(), mint, before)
	assert.Nil(t, actual)
	assert.Equal(t, currency.ErrNotFound, err)

	// A different mint is independent.
	_, err = s.GetHolderCountAtTime(context.Background(), "other-mint", now)
	assert.Equal(t, currency.ErrNotFound, err)
}

func testGetHolderCountsForDay(t *testing.T, s holder.Store) {
	ctx := context.Background()
	day := time.Date(2022, 05, 10, 0, 0, 0, 0, time.UTC)

	// mintA: a prior-day record plus two on `day` (close = 8 at 20:00).
	require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: "mintA", HolderCount: 1, Time: day.Add(-15 * time.Hour)}))
	require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: "mintA", HolderCount: 5, Time: day.Add(10 * time.Hour)}))
	require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: "mintA", HolderCount: 8, Time: day.Add(20 * time.Hour)}))
	// mintB: a single record on `day`.
	require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: "mintB", HolderCount: 100, Time: day.Add(12 * time.Hour)}))
	// mintC: a record only on the next day — should be omitted for a `day` query.
	require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: "mintC", HolderCount: 50, Time: day.AddDate(0, 0, 1).Add(8 * time.Hour)}))

	queryT := time.Date(2022, 05, 10, 23, 59, 59, 0, time.UTC)
	res, err := s.GetHolderCountsForDay(ctx, []string{"mintA", "mintB", "mintC", "mintD"}, queryT)
	require.NoError(t, err)
	require.Len(t, res, 2)

	// mintA: close of the day = 8 at 20:00.
	require.Contains(t, res, "mintA")
	assert.EqualValues(t, 8, res["mintA"].HolderCount)
	assert.Equal(t, day.Add(20*time.Hour).Unix(), res["mintA"].Time.Unix())

	// mintB: its single same-day record.
	require.Contains(t, res, "mintB")
	assert.EqualValues(t, 100, res["mintB"].HolderCount)

	// mintC has no record on `day`; mintD has none at all — both omitted.
	assert.NotContains(t, res, "mintC")
	assert.NotContains(t, res, "mintD")

	// Empty input yields an empty map, not an error.
	empty, err := s.GetHolderCountsForDay(ctx, nil, queryT)
	require.NoError(t, err)
	assert.Empty(t, empty)
}

func testGetHolderCountsInRange(t *testing.T, s holder.Store) {
	var counts []currency.HolderCountRecord

	now := time.Now().UTC()
	mint := "test-mint"

	for i := 0; i < 100; i++ {
		counts = append(counts, currency.HolderCountRecord{
			Mint:        mint,
			HolderCount: uint64(1000 + i),
			Time:        now.Add(time.Duration(i) * time.Hour),
		})
	}

	for _, item := range counts {
		itemCopy := item
		require.NoError(t, s.PutHistoricalHolderCount(context.Background(), &itemCopy))
	}

	result, err := s.GetHolderCountsInRange(context.Background(), mint, query.IntervalRaw, counts[0].Time, counts[99].Time, query.Ascending)
	require.NoError(t, err)
	assert.Equal(t, len(result), 100)
	for i, item := range result {
		assert.Equal(t, counts[i].Time.Unix(), item.Time.Unix())
		assert.EqualValues(t, counts[i].HolderCount, item.HolderCount)
	}

	result, err = s.GetHolderCountsInRange(context.Background(), mint, query.IntervalRaw, counts[0].Time, counts[49].Time, query.Ascending)
	require.NoError(t, err)
	assert.Equal(t, len(result), 50)
	for i, item := range result {
		assert.Equal(t, counts[i].Time.Unix(), item.Time.Unix())
		assert.EqualValues(t, counts[i].HolderCount, item.HolderCount)
	}

	result, err = s.GetHolderCountsInRange(context.Background(), mint, query.IntervalRaw, counts[0].Time, counts[99].Time, query.Descending)
	require.NoError(t, err)
	assert.Equal(t, len(result), 100)
	for i, item := range result {
		assert.Equal(t, counts[99-i].Time.Unix(), item.Time.Unix())
		assert.EqualValues(t, counts[99-i].HolderCount, item.HolderCount)
	}

	for _, interval := range query.AllIntervals {
		_, err = s.GetHolderCountsInRange(context.Background(), mint, interval, counts[0].Time, counts[99].Time, query.Ascending)
		require.NoError(t, err)
	}
}

type holderPoint struct {
	time  time.Time
	count uint64
}

func testGetHolderCountsInRangeRollups(t *testing.T, s holder.Store) {
	ctx := context.Background()
	mint := "rollup-mint"
	at := func(year int, month time.Month, day, hour, min, sec int) time.Time {
		return time.Date(year, month, day, hour, min, sec, 0, time.UTC)
	}

	// Hour samples, Wednesday 2020-01-15. h1 and h2 share a minute.
	h1 := holderPoint{at(2020, time.January, 15, 10, 5, 0), 1}
	h2 := holderPoint{at(2020, time.January, 15, 10, 5, 30), 2}
	h3 := holderPoint{at(2020, time.January, 15, 10, 59, 59), 3}
	h4 := holderPoint{at(2020, time.January, 15, 11, 0, 0), 4}
	h5 := holderPoint{at(2020, time.January, 15, 11, 30, 0), 5}
	h6 := holderPoint{at(2020, time.January, 15, 12, 10, 0), 6}
	h7 := holderPoint{at(2020, time.January, 15, 12, 40, 0), 7}

	// Day samples, 2020-02-03 to 2020-02-05.
	d1 := holderPoint{at(2020, time.February, 3, 1, 0, 0), 11}
	d2 := holderPoint{at(2020, time.February, 3, 13, 0, 0), 12}
	d3 := holderPoint{at(2020, time.February, 3, 23, 59, 59), 13}
	d4 := holderPoint{at(2020, time.February, 4, 6, 0, 0), 14}
	d5 := holderPoint{at(2020, time.February, 4, 18, 0, 0), 15}
	d6 := holderPoint{at(2020, time.February, 5, 9, 0, 0), 16}
	d7 := holderPoint{at(2020, time.February, 5, 21, 0, 0), 17}

	// Week samples. 2020-03-01, 03-08 and 03-15 are Sundays; w2 is on
	// Saturday 03-07 and w3 on Sunday 03-08.
	w1 := holderPoint{at(2020, time.March, 2, 10, 0, 0), 21}
	w2 := holderPoint{at(2020, time.March, 7, 23, 0, 0), 22}
	w3 := holderPoint{at(2020, time.March, 8, 1, 0, 0), 23}
	w4 := holderPoint{at(2020, time.March, 11, 12, 0, 0), 24}
	w5 := holderPoint{at(2020, time.March, 15, 8, 0, 0), 25}
	w6 := holderPoint{at(2020, time.March, 20, 8, 0, 0), 26}

	// Month samples, 2021-04 to 2021-06. m2 and m3 are either side of the
	// April/May boundary.
	m1 := holderPoint{at(2021, time.April, 2, 12, 0, 0), 31}
	m2 := holderPoint{at(2021, time.April, 30, 23, 59, 59), 32}
	m3 := holderPoint{at(2021, time.May, 1, 0, 0, 0), 33}
	m4 := holderPoint{at(2021, time.May, 20, 12, 0, 0), 34}
	m5 := holderPoint{at(2021, time.June, 10, 12, 0, 0), 35}
	m6 := holderPoint{at(2021, time.June, 25, 12, 0, 0), 36}

	for _, p := range []holderPoint{h1, h2, h3, h4, h5, h6, h7, d1, d2, d3, d4, d5, d6, d7, w1, w2, w3, w4, w5, w6, m1, m2, m3, m4, m5, m6} {
		require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: mint, HolderCount: p.count, Time: p.time}))
	}
	// Another mint's later samples in the same hours must not become closes.
	for _, p := range []holderPoint{{h3.time.Add(500 * time.Millisecond), 901}, {h7.time.Add(10 * time.Minute), 902}} {
		require.NoError(t, s.PutHistoricalHolderCount(ctx, &currency.HolderCountRecord{Mint: "other-mint", HolderCount: p.count, Time: p.time}))
	}

	for _, tc := range []struct {
		name     string
		interval query.Interval
		start    time.Time
		end      time.Time
		ordering query.Ordering
		expected []holderPoint // nil means currency.ErrNotFound
	}{
		{"hour closes", query.IntervalHour, at(2020, time.January, 15, 10, 0, 0), at(2020, time.January, 15, 12, 59, 59), query.Ascending, []holderPoint{h3, h5, h7}},
		{"hour closes descending", query.IntervalHour, at(2020, time.January, 15, 10, 0, 0), at(2020, time.January, 15, 12, 59, 59), query.Descending, []holderPoint{h7, h5, h3}},
		{"hour start and end mid-bucket", query.IntervalHour, at(2020, time.January, 15, 11, 45, 0), at(2020, time.January, 15, 12, 15, 0), query.Ascending, []holderPoint{h5, h7}},
		{"hour start after end", query.IntervalHour, at(2020, time.January, 15, 12, 15, 0), at(2020, time.January, 15, 11, 45, 0), query.Ascending, []holderPoint{h5, h7}},
		{"hour end at a bucket start", query.IntervalHour, at(2020, time.January, 15, 10, 30, 0), h4.time, query.Ascending, []holderPoint{h3, h5}},
		{"hour end a nanosecond before a bucket start", query.IntervalHour, at(2020, time.January, 15, 10, 30, 0), h4.time.Add(-time.Nanosecond), query.Ascending, []holderPoint{h3}},
		{"day closes", query.IntervalDay, at(2020, time.February, 3, 0, 0, 0), at(2020, time.February, 5, 23, 59, 59), query.Ascending, []holderPoint{d3, d5, d7}},
		{"day start and end mid-bucket", query.IntervalDay, at(2020, time.February, 4, 20, 0, 0), at(2020, time.February, 5, 12, 0, 0), query.Ascending, []holderPoint{d5, d7}},
		{"day across a month boundary", query.IntervalDay, at(2021, time.April, 30, 12, 0, 0), at(2021, time.May, 1, 12, 0, 0), query.Ascending, []holderPoint{m2, m3}},
		{"week closes", query.IntervalWeek, at(2020, time.March, 1, 0, 0, 0), at(2020, time.March, 21, 23, 59, 59), query.Ascending, []holderPoint{w2, w4, w6}},
		{"week closes descending", query.IntervalWeek, at(2020, time.March, 1, 0, 0, 0), at(2020, time.March, 21, 23, 59, 59), query.Descending, []holderPoint{w6, w4, w2}},
		{"week splits Saturday from Sunday", query.IntervalWeek, at(2020, time.March, 7, 12, 0, 0), at(2020, time.March, 8, 12, 0, 0), query.Ascending, []holderPoint{w2, w4}},
		{"month closes", query.IntervalMonth, at(2021, time.April, 1, 0, 0, 0), at(2021, time.June, 30, 23, 59, 59), query.Ascending, []holderPoint{m2, m4, m6}},
		{"month across a month boundary", query.IntervalMonth, at(2021, time.April, 15, 0, 0, 0), m3.time, query.Ascending, []holderPoint{m2, m4}},
		{"month start and end mid-bucket", query.IntervalMonth, at(2021, time.May, 25, 0, 0, 0), at(2021, time.June, 5, 0, 0, 0), query.Ascending, []holderPoint{m4, m6}},
		{"raw", query.IntervalRaw, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Ascending, []holderPoint{h1, h2, h3, h4, h5}},
		{"second is raw", query.IntervalSecond, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Ascending, []holderPoint{h1, h2, h3, h4, h5}},
		{"minute is raw", query.IntervalMinute, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Ascending, []holderPoint{h1, h2, h3, h4, h5}},
		{"minute is raw descending", query.IntervalMinute, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Descending, []holderPoint{h5, h4, h3, h2, h1}},
		{"raw start after end", query.IntervalRaw, at(2020, time.January, 15, 12, 15, 0), at(2020, time.January, 15, 11, 45, 0), query.Ascending, []holderPoint{h6}},
		{"raw bounds are nanosecond precise", query.IntervalRaw, h6.time.Add(time.Nanosecond), h7.time, query.Ascending, []holderPoint{h7}},
		{"raw nothing between nanosecond bounds", query.IntervalRaw, h5.time.Add(time.Nanosecond), h6.time.Add(-time.Nanosecond), query.Ascending, nil},
		{"hour with no samples", query.IntervalHour, at(2019, time.January, 1, 0, 0, 0), at(2019, time.January, 2, 0, 0, 0), query.Ascending, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual, err := s.GetHolderCountsInRange(ctx, mint, tc.interval, tc.start, tc.end, tc.ordering)
			if tc.expected == nil {
				assert.Equal(t, currency.ErrNotFound, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, actual, len(tc.expected))
			for i, p := range tc.expected {
				assert.Equal(t, p.time.UnixNano(), actual[i].Time.UnixNano(), "point %d", i)
				assert.EqualValues(t, p.count, actual[i].HolderCount, "point %d", i)
				assert.Equal(t, mint, actual[i].Mint, "point %d", i)
			}
		})
	}
}

func testLiveHolderCountRoundTrip(t *testing.T, s holder.Store) {
	ctx := context.Background()
	mint := "live-holder-mint"

	_, err := s.GetLiveHolderCount(ctx, mint)
	assert.Equal(t, currency.ErrNotFound, err)

	t1 := time.Date(2022, 03, 01, 10, 0, 0, 0, time.UTC)
	require.NoError(t, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        mint,
		HolderCount: 10,
		Time:        t1,
	}))

	actual, err := s.GetLiveHolderCount(ctx, mint)
	require.NoError(t, err)
	assert.Equal(t, mint, actual.Mint)
	assert.EqualValues(t, 10, actual.HolderCount)

	// Later timestamp advances.
	t2 := t1.Add(time.Hour)
	require.NoError(t, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        mint,
		HolderCount: 20,
		Time:        t2,
	}))

	actual, err = s.GetLiveHolderCount(ctx, mint)
	require.NoError(t, err)
	assert.EqualValues(t, 20, actual.HolderCount)

	// Equal timestamp is stale.
	assert.Equal(t, currency.ErrStaleHolderState, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        mint,
		HolderCount: 30,
		Time:        t2,
	}))

	// Earlier timestamp is stale.
	assert.Equal(t, currency.ErrStaleHolderState, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        mint,
		HolderCount: 30,
		Time:        t1,
	}))

	// Unchanged after stale attempts.
	actual, err = s.GetLiveHolderCount(ctx, mint)
	require.NoError(t, err)
	assert.EqualValues(t, 20, actual.HolderCount)
}

func testGetAllLiveHolderCounts(t *testing.T, s holder.Store) {
	ctx := context.Background()

	_, err := s.GetAllLiveHolderCounts(ctx)
	assert.Equal(t, currency.ErrNotFound, err)

	now := time.Now().UTC()
	require.NoError(t, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        "mint-all-live-1",
		HolderCount: 100,
		Time:        now,
	}))

	counts, err := s.GetAllLiveHolderCounts(ctx)
	require.NoError(t, err)
	assert.Len(t, counts, 1)
	assert.EqualValues(t, 100, counts["mint-all-live-1"].HolderCount)

	require.NoError(t, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        "mint-all-live-2",
		HolderCount: 200,
		Time:        now,
	}))

	counts, err = s.GetAllLiveHolderCounts(ctx)
	require.NoError(t, err)
	assert.Len(t, counts, 2)
	assert.EqualValues(t, 100, counts["mint-all-live-1"].HolderCount)
	assert.EqualValues(t, 200, counts["mint-all-live-2"].HolderCount)

	// Updating one mint is reflected.
	require.NoError(t, s.PutLiveHolderCount(ctx, &currency.HolderCountRecord{
		Mint:        "mint-all-live-1",
		HolderCount: 150,
		Time:        now.Add(time.Hour),
	}))

	counts, err = s.GetAllLiveHolderCounts(ctx)
	require.NoError(t, err)
	assert.Len(t, counts, 2)
	assert.EqualValues(t, 150, counts["mint-all-live-1"].HolderCount)
	assert.EqualValues(t, 200, counts["mint-all-live-2"].HolderCount)
}
