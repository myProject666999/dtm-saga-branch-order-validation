package registry

import (
	"time"

	"github.com/dtm-labs/logger"

	"github.com/dtm-labs/dtm/dtmsvr/config"
	"github.com/dtm-labs/dtm/dtmsvr/storage"
	"github.com/dtm-labs/dtm/dtmsvr/storage/boltdb"
	"github.com/dtm-labs/dtm/dtmsvr/storage/redis"
	"github.com/dtm-labs/dtm/dtmsvr/storage/sql"
)

var conf = &config.Config

// StorageFactory is factory to get storage instance.
type StorageFactory interface {
	// GetStorage will return the Storage instance.
	GetStorage() storage.Store
}

var sqlFac = &SingletonFactory{
	creatorFunction: func() storage.Store {
		return &sql.Store{}
	},
}

var storeFactorys = map[string]StorageFactory{
	"boltdb": &SingletonFactory{
		creatorFunction: func() storage.Store {
			return boltdb.NewStore(conf.Store.DataExpire, conf.RetryInterval)
		},
	},
	"redis": &SingletonFactory{
		creatorFunction: func() storage.Store {
			return &redis.Store{}
		},
	},
	"mysql":     sqlFac,
	"postgres":  sqlFac,
	"sqlserver": sqlFac,
}

var storeOverride storage.Store

// SetStoreForTest overrides the process-wide store.  Pass nil to restore
// config-based singleton lookup.  It is intended for tests and embedders that
// construct a store directly.
func SetStoreForTest(s storage.Store) {
	storeOverride = s
}

// SwapStoreForTest replaces the override and returns the previous value.  Test
// helpers can restore nested or pre-existing overrides during cleanup.
func SwapStoreForTest(s storage.Store) storage.Store {
	old := storeOverride
	storeOverride = s
	return old
}

// GetStore returns storage.Store
func GetStore() storage.Store {
	if storeOverride != nil {
		return storeOverride
	}
	return storeFactorys[conf.Store.Driver].GetStorage()
}

// WaitStoreUp wait for db to go up
func WaitStoreUp() {
	for err := GetStore().Ping(); err != nil; err = GetStore().Ping() {
		logger.Infof("wait store up: %v", err)
		time.Sleep(3 * time.Second)
	}
}
