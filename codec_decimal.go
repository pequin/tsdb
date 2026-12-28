// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tsdb

import (
	"fmt"
	"math"
	"unsafe"

	"github.com/pequin/dnum"
)

// maxDecimalPlaces is the largest number of decimal places of a dnum.Decimal.
const maxDecimalPlaces = 18

// pow10 holds every power of ten that an int64 can hold.
var pow10 = [maxDecimalPlaces + 1]int64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
}

// encodeDecimals packs one column of n decimals into col: the mantissas as
// int64 deltas split into 8 byte lanes, then one byte of places for each row.
// The value of a row is at base + i*stride.
//
// Neighbouring prices differ little only when they are counted in the same
// unit, so all mantissas are brought to the largest number of places in the
// column. If one of them does not fit, every row keeps its own places.
func encodeDecimals(col []byte, base unsafe.Pointer, stride uintptr, n int) {
	common, fits := commonPlaces(base, stride, n)
	var prev uint64
	for i := range n {
		mant, places := (*dnum.Decimal)(unsafe.Add(base, uintptr(i)*stride)).Parts()
		if fits {
			mant, places = mant*pow10[common-places], common
		}
		u := uint64(mant) //nolint:gosec // Modular delta over two's complement bits is lossless.
		splitPut8(col, n, i, u-prev)
		prev = u
		col[8*n+i] = uint8(places) //nolint:gosec // A Decimal has 0 to 18 places.
	}
}

// commonPlaces returns the largest number of places in a column and whether
// every mantissa of the column fits into int64 with that many places.
func commonPlaces(base unsafe.Pointer, stride uintptr, n int) (common int, fits bool) {
	for i := range n {
		_, places := (*dnum.Decimal)(unsafe.Add(base, uintptr(i)*stride)).Parts()
		common = max(common, places)
	}
	for i := range n {
		mant, places := (*dnum.Decimal)(unsafe.Add(base, uintptr(i)*stride)).Parts()
		limit := math.MaxInt64 / pow10[common-places]
		if mant > limit || mant < -limit {
			return common, false
		}
	}
	return common, true
}

// decodeDecimals inverts encodeDecimals.
func decodeDecimals(col []byte, base unsafe.Pointer, stride uintptr, n int) error {
	var acc uint64
	for i := range n {
		acc += splitGet8(col, n, i)
		mant, places := int64(acc), int(col[8*n+i]) //nolint:gosec // Inverse of the modular delta over two's complement bits.
		d, err := dnum.New(mant, places)
		if err != nil {
			return fmt.Errorf("%w: decimal with mantissa %d and %d places", ErrCorruptDatabase, mant, places)
		}
		*(*dnum.Decimal)(unsafe.Add(base, uintptr(i)*stride)) = d
	}
	return nil
}
