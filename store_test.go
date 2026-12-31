package kvstore_test

import (
	"testing"

	"github.com/aradhyam219/transactional_key_value_store"
)

func TestStoreKeyLifecycle(t *testing.T) {
	var store kvstore.Store
	const key = "balance:alice"

	if _, found := store.Get(key); found {
		t.Fatal("key exists in a new store")
	}

	store.Set(key, "10")
	if value, found := store.Get(key); value != "10" || !found {
		t.Fatalf("Get after Set = %q, %t; want %q, true", value, found, "10")
	}

	store.Set(key, "18")
	if value, found := store.Get(key); value != "18" || !found {
		t.Fatalf("Get after overwrite = %q, %t; want %q, true", value, found, "18")
	}

	store.Delete(key)
	if _, found := store.Get(key); found {
		t.Fatal("key still exists after Delete")
	}
}

func TestStoreEmptyValue(t *testing.T) {
	var store kvstore.Store
	store.Set("empty", "")
	if value, found := store.Get("empty"); value != "" || !found {
		t.Fatalf("Get for an empty value = %q, %t; want an empty string and true", value, found)
	}
}
