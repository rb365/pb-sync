//go:build rocks

package main

import "github.com/linxGnu/grocksdb"

func init() {
	engineName = "rocksdb"
	openStore = func(dir string) (store, error) {
		opts := grocksdb.NewDefaultOptions()
		opts.SetCreateIfMissing(true)
		db, err := grocksdb.OpenDb(opts, dir)
		if err != nil {
			return nil, err
		}
		return &rocksStore{db: db, ro: grocksdb.NewDefaultReadOptions()}, nil
	}
}

type rocksStore struct {
	db *grocksdb.DB
	ro *grocksdb.ReadOptions
}

func (r *rocksStore) Get(key []byte) ([]byte, error) {
	v, err := r.db.GetBytes(r.ro, key)
	return v, err
}

func (r *rocksStore) Write(kvs [][2][]byte, sync bool) error {
	b := grocksdb.NewWriteBatch()
	defer b.Destroy()
	for _, kv := range kvs {
		b.Put(kv[0], kv[1])
	}
	wo := grocksdb.NewDefaultWriteOptions()
	defer wo.Destroy()
	wo.SetSync(sync)
	return r.db.Write(wo, b)
}

func (r *rocksStore) Scan(prefix []byte, reverse bool, fn func(k, v []byte) bool) error {
	upper := append(append([]byte{}, prefix[:len(prefix)-1]...), prefix[len(prefix)-1]+1)
	ro := grocksdb.NewDefaultReadOptions()
	ro.SetIterateUpperBound(upper)
	defer ro.Destroy()
	it := r.db.NewIterator(ro)
	defer it.Close()
	if reverse {
		for it.SeekForPrev(upper); it.Valid(); it.Prev() {
			k := it.Key()
			v := it.Value()
			ok := len(k.Data()) >= len(prefix) && string(k.Data()[:len(prefix)]) == string(prefix) && fn(k.Data(), v.Data())
			k.Free()
			v.Free()
			if !ok {
				break
			}
		}
	} else {
		for it.Seek(prefix); it.Valid(); it.Next() {
			k := it.Key()
			v := it.Value()
			ok := fn(k.Data(), v.Data())
			k.Free()
			v.Free()
			if !ok {
				break
			}
		}
	}
	return it.Err()
}

func (r *rocksStore) Close() error { r.db.Close(); return nil }
