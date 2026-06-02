// Copyright Istio Authors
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

package typemap_test

import (
	"testing"

	"istio.io/istio/pkg/ptr"
	"istio.io/istio/pkg/test/util/assert"
	"istio.io/istio/pkg/typemap"
)

type TestStruct struct {
	Field string
}

type TestInterface[T any] interface {
	Foo() T
}

func (t TestStruct) Foo() string {
	return t.Field
}

func TestTypeMap(t *testing.T) {
	tm := typemap.NewTypeMap()
	typemap.Set(tm, 1)
	typemap.Set(tm, int32(2))
	typemap.Set(tm, "old")
	typemap.Set(tm, "string")
	typemap.Set(tm, TestStruct{Field: "inner"})
	typemap.Set(tm, &TestStruct{Field: "pointer"})
	typemap.Set[TestInterface[string]](tm, TestStruct{Field: "interface"})

	assert.Equal(t, typemap.Get[int](tm), ptr.Of(1))
	assert.Equal(t, typemap.Get[int32](tm), ptr.Of(int32(2)))
	assert.Equal(t, typemap.Get[string](tm), ptr.Of("string"))
	assert.Equal(t, typemap.Get[*TestStruct](tm), ptr.Of(&TestStruct{Field: "pointer"}))
	assert.Equal(t, typemap.Get[TestInterface[string]](tm), ptr.Of(TestInterface[string](TestStruct{Field: "interface"})))
}

func TestHas(t *testing.T) {
	tm := typemap.NewTypeMap()

	assert.Equal(t, typemap.Has[int](tm), false)
	assert.Equal(t, typemap.Has[string](tm), false)

	typemap.Set(tm, 42)
	typemap.Set(tm, "hello")
	typemap.Set(tm, &TestStruct{Field: "ptr"})
	typemap.Set[TestInterface[string]](tm, TestStruct{Field: "iface"})

	assert.Equal(t, typemap.Has[int](tm), true)
	assert.Equal(t, typemap.Has[string](tm), true)
	assert.Equal(t, typemap.Has[*TestStruct](tm), true)
	assert.Equal(t, typemap.Has[TestInterface[string]](tm), true)

	assert.Equal(t, typemap.Has[int32](tm), false)
	assert.Equal(t, typemap.Has[int64](tm), false)
}

func TestDelete(t *testing.T) {
	tm := typemap.NewTypeMap()

	assert.Equal(t, typemap.Delete[int](tm), false)

	typemap.Set(tm, 1)
	typemap.Set(tm, int32(2))
	typemap.Set(tm, "str")
	typemap.Set(tm, &TestStruct{Field: "ptr"})
	typemap.Set[TestInterface[string]](tm, TestStruct{Field: "iface"})

	assert.Equal(t, typemap.Delete[int](tm), true)
	assert.Equal(t, typemap.Has[int](tm), false)
	assert.Equal(t, typemap.Get[int](tm), (*int)(nil))

	assert.Equal(t, typemap.Delete[int32](tm), true)
	assert.Equal(t, typemap.Has[int32](tm), false)

	assert.Equal(t, typemap.Delete[string](tm), true)
	assert.Equal(t, typemap.Has[string](tm), false)

	assert.Equal(t, typemap.Delete[*TestStruct](tm), true)
	assert.Equal(t, typemap.Has[*TestStruct](tm), false)

	assert.Equal(t, typemap.Delete[TestInterface[string]](tm), true)
	assert.Equal(t, typemap.Has[TestInterface[string]](tm), false)

	assert.Equal(t, typemap.Delete[int](tm), false)
	assert.Equal(t, typemap.Delete[bool](tm), false)
}
