// Package tests holds the shared conformance suite run against every
// exchange.Store implementation.
package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/ocp-server/database/query"
	"github.com/code-payments/ocp-server/ocp/data/currency"
	"github.com/code-payments/ocp-server/ocp/data/currency/exchange"
)

func RunStoreTests(t *testing.T, s exchange.Store, teardown func()) {
	for _, tf := range []func(t *testing.T, s exchange.Store){
		testExchangeRateRoundTrip,
		testGetExchangeRatesInRange,
		testGetExchangeRatesInRangeRollups,
	} {
		tf(t, s)
		teardown()
	}
}

func testExchangeRateRoundTrip(t *testing.T, s exchange.Store) {
	now := time.Date(2021, 01, 29, 13, 0, 5, 0, time.UTC)

	record, err := s.GetAllExchangeRates(context.Background(), now)
	assert.Nil(t, record)
	assert.Equal(t, currency.ErrNotFound, err)

	rates := map[string]float64{
		"usd": 0.000055,
		"cad": 0.00007,
	}
	require.NoError(t, s.PutExchangeRates(context.Background(), &currency.MultiRateRecord{
		Time:  now,
		Rates: rates,
	}))

	// Overwrite should fail
	assert.Equal(t, currency.ErrExists, s.PutExchangeRates(context.Background(), &currency.MultiRateRecord{
		Time:  now,
		Rates: rates,
	}))

	// Test GetExchangeRate(), it should return the USD record
	single, err := s.GetExchangeRate(context.Background(), "usd", now)
	require.NoError(t, err)
	assert.Equal(t, now.Unix(), single.Time.Unix())
	assert.EqualValues(t, rates["usd"], single.Rate)

	// Test GetAllExchangeRates(), it should return all recent rates
	record, err = s.GetAllExchangeRates(context.Background(), now)
	require.NoError(t, err)

	assert.Equal(t, now.Unix(), record.Time.Unix())
	assert.EqualValues(t, rates, record.Rates)

	// a later time the same day returns the most recent entry
	record, err = s.GetAllExchangeRates(context.Background(), time.Date(2021, 01, 29, 14, 0, 5, 0, time.UTC))
	require.NoError(t, err)

	assert.Equal(t, now.Unix(), record.Time.Unix())
	assert.EqualValues(t, rates, record.Rates)

	// a later day still returns the most recent entry at or before the timestamp
	tomorrow := time.Date(2021, 01, 30, 0, 0, 0, 0, time.UTC)
	record, err = s.GetAllExchangeRates(context.Background(), tomorrow)
	require.NoError(t, err)
	assert.Equal(t, now.Unix(), record.Time.Unix())
	assert.EqualValues(t, rates, record.Rates)

	// a time before any record exists is not found
	before := time.Date(2021, 01, 28, 0, 0, 0, 0, time.UTC)
	record, err = s.GetAllExchangeRates(context.Background(), before)
	assert.Nil(t, record)
	assert.Equal(t, currency.ErrNotFound, err)
}

func testGetExchangeRatesInRange(t *testing.T, s exchange.Store) {
	var rates []currency.MultiRateRecord

	now := time.Now().UTC()

	for i := 0; i < 100; i++ {
		rates = append(rates, currency.MultiRateRecord{
			Time: now.Add(time.Duration(i) * time.Hour),
			Rates: map[string]float64{
				"usd": (0.000058 + float64(i/10000)),
				"cad": (0.00008 + float64(i/10000)),
			},
		})
	}

	record, err := s.GetAllExchangeRates(context.Background(), rates[0].Time)
	assert.Nil(t, record)
	assert.Equal(t, currency.ErrNotFound, err)

	for _, item := range rates {
		require.NoError(t, s.PutExchangeRates(context.Background(), &item))
	}

	result, err := s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalRaw, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
	assert.Equal(t, len(result), 100)
	for i, item := range result {
		assert.Equal(t, rates[i].Time.Unix(), item.Time.Unix())
		assert.EqualValues(t, rates[i].Rates["usd"], item.Rate)
	}

	result, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalRaw, rates[0].Time, rates[49].Time, query.Ascending)
	require.NoError(t, err)
	assert.Equal(t, len(result), 50)
	for i, item := range result {
		assert.Equal(t, rates[i].Time.Unix(), item.Time.Unix())
		assert.EqualValues(t, rates[i].Rates["usd"], item.Rate)
	}

	result, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalRaw, rates[0].Time, rates[99].Time, query.Descending)
	require.NoError(t, err)
	assert.Equal(t, len(result), 100)
	for i, item := range result {
		assert.Equal(t, rates[99-i].Time.Unix(), item.Time.Unix())
		assert.EqualValues(t, rates[99-i].Rates["usd"], item.Rate)
	}

	_, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalSecond, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
	_, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalMinute, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
	_, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalHour, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
	_, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalDay, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
	_, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalWeek, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
	_, err = s.GetExchangeRatesInRange(context.Background(), "usd", query.IntervalMonth, rates[0].Time, rates[99].Time, query.Ascending)
	require.NoError(t, err)
}

type ratePoint struct {
	time time.Time
	rate float64
}

func testGetExchangeRatesInRangeRollups(t *testing.T, s exchange.Store) {
	ctx := context.Background()
	at := func(year int, month time.Month, day, hour, min, sec int) time.Time {
		return time.Date(year, month, day, hour, min, sec, 0, time.UTC)
	}

	// Hour samples, Wednesday 2020-01-15. h1 and h2 share a minute.
	h1 := ratePoint{at(2020, time.January, 15, 10, 5, 0), 1}
	h2 := ratePoint{at(2020, time.January, 15, 10, 5, 30), 2}
	h3 := ratePoint{at(2020, time.January, 15, 10, 59, 59), 3}
	h4 := ratePoint{at(2020, time.January, 15, 11, 0, 0), 4}
	h5 := ratePoint{at(2020, time.January, 15, 11, 30, 0), 5}
	h6 := ratePoint{at(2020, time.January, 15, 12, 10, 0), 6}
	h7 := ratePoint{at(2020, time.January, 15, 12, 40, 0), 7}

	// Day samples, 2020-02-03 to 2020-02-05.
	d1 := ratePoint{at(2020, time.February, 3, 1, 0, 0), 11}
	d2 := ratePoint{at(2020, time.February, 3, 13, 0, 0), 12}
	d3 := ratePoint{at(2020, time.February, 3, 23, 59, 59), 13}
	d4 := ratePoint{at(2020, time.February, 4, 6, 0, 0), 14}
	d5 := ratePoint{at(2020, time.February, 4, 18, 0, 0), 15}
	d6 := ratePoint{at(2020, time.February, 5, 9, 0, 0), 16}
	d7 := ratePoint{at(2020, time.February, 5, 21, 0, 0), 17}

	// Week samples. 2020-03-01, 03-08 and 03-15 are Sundays; w2 is on
	// Saturday 03-07 and w3 on Sunday 03-08.
	w1 := ratePoint{at(2020, time.March, 2, 10, 0, 0), 21}
	w2 := ratePoint{at(2020, time.March, 7, 23, 0, 0), 22}
	w3 := ratePoint{at(2020, time.March, 8, 1, 0, 0), 23}
	w4 := ratePoint{at(2020, time.March, 11, 12, 0, 0), 24}
	w5 := ratePoint{at(2020, time.March, 15, 8, 0, 0), 25}
	w6 := ratePoint{at(2020, time.March, 20, 8, 0, 0), 26}

	// Month samples, 2021-04 to 2021-06. m2 and m3 are either side of the
	// April/May boundary.
	m1 := ratePoint{at(2021, time.April, 2, 12, 0, 0), 31}
	m2 := ratePoint{at(2021, time.April, 30, 23, 59, 59), 32}
	m3 := ratePoint{at(2021, time.May, 1, 0, 0, 0), 33}
	m4 := ratePoint{at(2021, time.May, 20, 12, 0, 0), 34}
	m5 := ratePoint{at(2021, time.June, 10, 12, 0, 0), 35}
	m6 := ratePoint{at(2021, time.June, 25, 12, 0, 0), 36}

	// Each sample is written with a usd and a cad rate; the cases query usd.
	for _, p := range []ratePoint{h1, h2, h3, h4, h5, h6, h7, d1, d2, d3, d4, d5, d6, d7, w1, w2, w3, w4, w5, w6, m1, m2, m3, m4, m5, m6} {
		require.NoError(t, s.PutExchangeRates(ctx, &currency.MultiRateRecord{
			Time:  p.time,
			Rates: map[string]float64{"usd": p.rate, "cad": p.rate + 100},
		}))
	}

	// Samples in the hours 09:00 and 10:00 of 2022-01-10, where some lack usd.
	// The 09:00 close (x2) has no usd rate, so that hour gives no usd point,
	// even though x1 earlier in the hour has one.
	x1 := at(2022, time.January, 10, 9, 10, 0)
	x2 := at(2022, time.January, 10, 9, 50, 0)
	x3 := at(2022, time.January, 10, 10, 10, 0)
	x4 := at(2022, time.January, 10, 10, 40, 0)
	for _, r := range []currency.MultiRateRecord{
		{Time: x1, Rates: map[string]float64{"usd": 41, "cad": 141}},
		{Time: x2, Rates: map[string]float64{"cad": 142}},
		{Time: x3, Rates: map[string]float64{"cad": 143}},
		{Time: x4, Rates: map[string]float64{"usd": 44, "cad": 144}},
	} {
		require.NoError(t, s.PutExchangeRates(ctx, &r))
	}

	for _, tc := range []struct {
		name     string
		symbol   string
		interval query.Interval
		start    time.Time
		end      time.Time
		ordering query.Ordering
		expected []ratePoint // nil means currency.ErrNotFound
	}{
		{"hour closes", "usd", query.IntervalHour, at(2020, time.January, 15, 10, 0, 0), at(2020, time.January, 15, 12, 59, 59), query.Ascending, []ratePoint{h3, h5, h7}},
		{"hour closes descending", "usd", query.IntervalHour, at(2020, time.January, 15, 10, 0, 0), at(2020, time.January, 15, 12, 59, 59), query.Descending, []ratePoint{h7, h5, h3}},
		{"hour start and end mid-bucket", "usd", query.IntervalHour, at(2020, time.January, 15, 11, 45, 0), at(2020, time.January, 15, 12, 15, 0), query.Ascending, []ratePoint{h5, h7}},
		{"hour start after end", "usd", query.IntervalHour, at(2020, time.January, 15, 12, 15, 0), at(2020, time.January, 15, 11, 45, 0), query.Ascending, []ratePoint{h5, h7}},
		{"hour end at a bucket start", "usd", query.IntervalHour, at(2020, time.January, 15, 10, 30, 0), h4.time, query.Ascending, []ratePoint{h3, h5}},
		{"hour end a nanosecond before a bucket start", "usd", query.IntervalHour, at(2020, time.January, 15, 10, 30, 0), h4.time.Add(-time.Nanosecond), query.Ascending, []ratePoint{h3}},
		{"day closes", "usd", query.IntervalDay, at(2020, time.February, 3, 0, 0, 0), at(2020, time.February, 5, 23, 59, 59), query.Ascending, []ratePoint{d3, d5, d7}},
		{"day start and end mid-bucket", "usd", query.IntervalDay, at(2020, time.February, 4, 20, 0, 0), at(2020, time.February, 5, 12, 0, 0), query.Ascending, []ratePoint{d5, d7}},
		{"day across a month boundary", "usd", query.IntervalDay, at(2021, time.April, 30, 12, 0, 0), at(2021, time.May, 1, 12, 0, 0), query.Ascending, []ratePoint{m2, m3}},
		{"week closes", "usd", query.IntervalWeek, at(2020, time.March, 1, 0, 0, 0), at(2020, time.March, 21, 23, 59, 59), query.Ascending, []ratePoint{w2, w4, w6}},
		{"week closes descending", "usd", query.IntervalWeek, at(2020, time.March, 1, 0, 0, 0), at(2020, time.March, 21, 23, 59, 59), query.Descending, []ratePoint{w6, w4, w2}},
		{"week splits Saturday from Sunday", "usd", query.IntervalWeek, at(2020, time.March, 7, 12, 0, 0), at(2020, time.March, 8, 12, 0, 0), query.Ascending, []ratePoint{w2, w4}},
		{"month closes", "usd", query.IntervalMonth, at(2021, time.April, 1, 0, 0, 0), at(2021, time.June, 30, 23, 59, 59), query.Ascending, []ratePoint{m2, m4, m6}},
		{"month across a month boundary", "usd", query.IntervalMonth, at(2021, time.April, 15, 0, 0, 0), m3.time, query.Ascending, []ratePoint{m2, m4}},
		{"month start and end mid-bucket", "usd", query.IntervalMonth, at(2021, time.May, 25, 0, 0, 0), at(2021, time.June, 5, 0, 0, 0), query.Ascending, []ratePoint{m4, m6}},
		{"raw", "usd", query.IntervalRaw, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Ascending, []ratePoint{h1, h2, h3, h4, h5}},
		{"second is raw", "usd", query.IntervalSecond, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Ascending, []ratePoint{h1, h2, h3, h4, h5}},
		{"minute is raw", "usd", query.IntervalMinute, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Ascending, []ratePoint{h1, h2, h3, h4, h5}},
		{"minute is raw descending", "usd", query.IntervalMinute, at(2020, time.January, 15, 10, 0, 0), h5.time, query.Descending, []ratePoint{h5, h4, h3, h2, h1}},
		{"raw start after end", "usd", query.IntervalRaw, at(2020, time.January, 15, 12, 15, 0), at(2020, time.January, 15, 11, 45, 0), query.Ascending, []ratePoint{h6}},
		{"raw bounds are nanosecond precise", "usd", query.IntervalRaw, h6.time.Add(time.Nanosecond), h7.time, query.Ascending, []ratePoint{h7}},
		{"raw nothing between nanosecond bounds", "usd", query.IntervalRaw, h5.time.Add(time.Nanosecond), h6.time.Add(-time.Nanosecond), query.Ascending, nil},
		{"hour with no samples", "usd", query.IntervalHour, at(2019, time.January, 1, 0, 0, 0), at(2019, time.January, 2, 0, 0, 0), query.Ascending, nil},
		{"close lacking the symbol gives no point", "usd", query.IntervalHour, at(2022, time.January, 10, 9, 0, 0), at(2022, time.January, 10, 10, 59, 59), query.Ascending, []ratePoint{{x4, 44}}},
		{"close lacking the symbol, only bucket", "usd", query.IntervalHour, at(2022, time.January, 10, 9, 0, 0), at(2022, time.January, 10, 9, 59, 59), query.Ascending, nil},
		{"close with the symbol", "cad", query.IntervalHour, at(2022, time.January, 10, 9, 0, 0), at(2022, time.January, 10, 10, 59, 59), query.Ascending, []ratePoint{{x2, 142}, {x4, 144}}},
		{"day close with the symbol", "usd", query.IntervalDay, at(2022, time.January, 10, 0, 0, 0), at(2022, time.January, 10, 23, 59, 59), query.Ascending, []ratePoint{{x4, 44}}},
		{"raw skips samples lacking the symbol", "usd", query.IntervalRaw, at(2022, time.January, 10, 9, 0, 0), at(2022, time.January, 10, 10, 59, 59), query.Ascending, []ratePoint{{x1, 41}, {x4, 44}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual, err := s.GetExchangeRatesInRange(ctx, tc.symbol, tc.interval, tc.start, tc.end, tc.ordering)
			if tc.expected == nil {
				assert.Equal(t, currency.ErrNotFound, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, actual, len(tc.expected))
			for i, p := range tc.expected {
				assert.Equal(t, p.time.UnixNano(), actual[i].Time.UnixNano(), "point %d", i)
				assert.EqualValues(t, p.rate, actual[i].Rate, "point %d", i)
				assert.Equal(t, tc.symbol, actual[i].Symbol, "point %d", i)
			}
		})
	}
}
