package gomessagebroker

import (
	"fmt"
	"sync"
)

// AdapterFactory creates an adapter from its configuration map. The
// supported keys are documented per adapter in docs/.
type AdapterFactory func(config map[string]interface{}) (Broker, error)

var (
	registryMu sync.RWMutex
	registry   = make(map[string]AdapterFactory)
)

// Register makes an adapter available to New under name. It is meant to be
// called from an adapter package's init function and panics if factory is
// nil or name is already registered.
func Register(name string, factory AdapterFactory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	if factory == nil {
		panic("gomessagebroker: Register adapter factory is nil")
	}
	if _, dup := registry[name]; dup {
		panic("gomessagebroker: Register called twice for adapter " + name)
	}
	registry[name] = factory
}

// New creates the adapter registered under name with config. It returns an
// error if no adapter with that name was registered, typically because its
// package was not imported.
func New(name string, config map[string]interface{}) (Broker, error) {
	registryMu.RLock()
	factory, ok := registry[name]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("gomessagebroker: unknown adapter %q (forgotten import?)", name)
	}
	return factory(config)
}
