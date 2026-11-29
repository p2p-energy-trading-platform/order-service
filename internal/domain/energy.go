package domain

import (
	"math"
	"time"
)

const (
	ReadingMaxAge     = 60 * time.Second
	ReadingFutureSkew = 5 * time.Second
)

func ValidateReading(measuredAt time.Time, solarKW, netKW float64, now time.Time) error {
	if measuredAt.IsZero() || measuredAt.Before(now.Add(-ReadingMaxAge)) || measuredAt.After(now.Add(ReadingFutureSkew)) {
		return ErrReadingStale
	}
	if math.IsNaN(solarKW) || math.IsInf(solarKW, 0) || solarKW < 0 || math.IsNaN(netKW) || math.IsInf(netKW, 0) {
		return ErrReadingStale
	}
	return nil
}

func SlotCapacityWH(ratedSolarKW float64) (int64, error) {
	if math.IsNaN(ratedSolarKW) || math.IsInf(ratedSolarKW, 0) || ratedSolarKW <= 0 {
		return 0, ErrEnergyInsufficient
	}
	capacity := ratedSolarKW * 1000 * 0.5
	if capacity >= float64(math.MaxInt64) {
		return 0, ErrEnergyInsufficient
	}
	return int64(math.Floor(capacity)), nil
}
