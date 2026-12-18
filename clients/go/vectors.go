package hevlayer

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"reflect"
	"strings"
)

// EncodeVector returns standard base64 of little-endian float32 values.
func EncodeVector(values []float32) string {
	data := make([]byte, 4*len(values))
	for i, n := range values {
		binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(n))
	}
	return base64.StdEncoding.EncodeToString(data)
}

func halfFloat(bits uint16) float32 {
	sign := uint32(bits>>15) << 31
	exponent := uint32(bits>>10) & 31
	fraction := uint32(bits & 1023)
	switch exponent {
	case 0:
		// Subnormals are integer multiples of 2^-24.
		return math.Float32frombits(sign | math.Float32bits(float32(fraction)*0x1p-24))
	case 31:
		return math.Float32frombits(sign | 0x7f800000 | fraction<<13)
	default:
		return math.Float32frombits(sign | (exponent+112)<<23 | fraction<<13)
	}
}

// DecodeVector decodes f32 (default), f16 or signed i8 into float32 values.
func DecodeVector(encoded, dtype string) ([]float32, error) {
	width := 4
	switch dtype {
	case "", "f32":
	case "f16":
		width = 2
	case "i8":
		width = 1
	default:
		return nil, fmt.Errorf("unsupported vector dtype %q", dtype)
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	if len(data)%width != 0 {
		return nil, fmt.Errorf("invalid vector byte length %d for %s", len(data), dtype)
	}
	result := make([]float32, len(data)/width)
	for i := range result {
		switch width {
		case 4:
			result[i] = math.Float32frombits(binary.LittleEndian.Uint32(data[4*i:]))
		case 2:
			result[i] = halfFloat(binary.LittleEndian.Uint16(data[2*i:]))
		case 1:
			result[i] = float32(int8(data[i]))
		}
	}
	return result, nil
}

func encodeDense(value any) (any, bool) {
	switch v := value.(type) {
	case []float32:
		if len(v) > 0 {
			return EncodeVector(v), true
		}
	case []float64:
		if len(v) == 0 {
			break
		}
		numbers := make([]float32, len(v))
		for i, n := range v {
			numbers[i] = float32(n)
		}
		return EncodeVector(numbers), true
	case []any:
		if len(v) == 0 {
			break
		}
		numbers := make([]float32, len(v))
		for i, n := range v {
			number := reflect.ValueOf(n)
			if !number.IsValid() || !number.CanConvert(reflect.TypeFor[float32]()) {
				return value, false
			}
			numbers[i] = number.Convert(reflect.TypeFor[float32]()).Interface().(float32)
		}
		return EncodeVector(numbers), true
	}
	return value, false
}

// Rows and columns can be concrete slices (e.g. []map[string]any or [][]float32)
// or []any. Widen to []any only when a replacement is needed.
func mapChanged(value any, change func(any) (any, bool)) (any, bool) {
	items := reflect.ValueOf(value)
	if items.Kind() != reflect.Slice {
		return value, false
	}
	var copyItems []any
	for i := 0; i < items.Len(); i++ {
		if replacement, ok := change(items.Index(i).Interface()); ok {
			if copyItems == nil {
				copyItems = make([]any, items.Len())
				for j := range copyItems {
					copyItems[j] = items.Index(j).Interface()
				}
			}
			copyItems[i] = replacement
		}
	}
	if copyItems == nil {
		return value, false
	}
	return copyItems, true
}

func stringMap(value any) map[string]any {
	if fields, ok := value.(map[string]any); ok {
		return fields
	}
	v := reflect.ValueOf(value)
	if v.Kind() != reflect.Map || v.Type().Key().Kind() != reflect.String {
		return nil
	}
	fields := make(map[string]any, v.Len())
	iter := v.MapRange()
	for iter.Next() {
		fields[iter.Key().String()] = iter.Value().Interface()
	}
	return fields
}

func prepareWrite(body TurbopufferWriteRequest) TurbopufferWriteRequest {
	names := map[string]bool{"vector": true}
	for name, field := range stringMap(body["schema"]) {
		config := stringMap(field)
		kind, ok := field.(string)
		if !ok {
			kind, _ = config["type"].(string)
		}
		if strings.HasSuffix(kind, "[]") {
			delete(names, name)
		} else if config["ann"] == true || reflect.ValueOf(config["ann"]).Kind() == reflect.Map {
			names[name] = true
		}
	}
	encodeFields := func(value any, columns bool) (any, bool) {
		fields := stringMap(value)
		var result map[string]any
		for name := range names {
			item, ok := fields[name]
			if !ok {
				continue
			}
			var updated any
			var changed bool
			if columns {
				updated, changed = mapChanged(item, encodeDense)
			} else {
				updated, changed = encodeDense(item)
			}
			if changed {
				if result == nil {
					result = maps.Clone(fields)
				}
				result[name] = updated
			}
		}
		if result == nil {
			return value, false
		}
		return result, true
	}
	rows, rowsChanged := mapChanged(body["upsert_rows"], func(row any) (any, bool) { return encodeFields(row, false) })
	columns, columnsChanged := encodeFields(body["upsert_columns"], true)
	if !rowsChanged && !columnsChanged {
		return body
	}
	result := maps.Clone(body)
	if rowsChanged {
		result["upsert_rows"] = rows
	}
	if columnsChanged {
		result["upsert_columns"] = columns
	}
	return result
}
