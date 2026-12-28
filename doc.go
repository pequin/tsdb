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

// Package tsdb is an embedded, file-based, columnar time-series database. Its
// only dependency is dnum, for exact decimal numbers.
//
// A database directory holds named stores. Each store is bound to an exported
// value struct whose fields are int64, uint64, float64, float32, uint8,
// bool, dnum.Decimal, or fixed one-dimensional arrays of them; tsdb adds a UTC
// nanosecond timestamp to every record. Records are batched in memory, preconditioned column by
// column, compressed with raw deflate, and appended to numbered segment files
// in exact write order.
//
// Typical use:
//
//	b := tsdb.New(dir)
//	b.Schema("trades", Trade{}, tsdb.MB, 256*tsdb.MB)
//	err := b.Create()
//
//	db, err := tsdb.Open(dir)
//	trades, err := tsdb.Store[Trade](db, "trades")
//	w, err := trades.Writer()
//	err = w.Write(time.Now(), Trade{Price: price, Buy: true})
//	r, err := trades.Reader(time.Time{}, time.Time{})
//	ts, trade, err := r.Read()
//
// A record is durable after the next successful Flush or Close. Writer and
// Reader are safe for concurrent use and start no goroutines.
package tsdb
