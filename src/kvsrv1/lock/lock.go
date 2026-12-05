package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	lockname string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck}
	// You may add code here
	lk.lockname = lockname
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
	    val, version, err := lk.ck.Get(lk.lockname)
	    if err == rpc.ErrNoKey {
	        // Lock is free, try to acquire it
	        err = lk.ck.Put(lk.lockname, "locked", 0)
	        if err == rpc.OK {
	            // Successfully acquired the lock
	            return
	        }
	    } else if err == rpc.OK && val == "available" {
	        // Lock is available, try to acquire it
	        err = lk.ck.Put(lk.lockname, "locked", version)
	        if err == rpc.OK {
	            // Successfully acquired the lock
	            return
	        }
		} else {
	        // Lock is held by someone else, wait for a bit and try again
	        time.Sleep(time.Millisecond * 100)
		}
	}
}

func (lk *Lock) Release() {
	// Your code here
	_, version, _ := lk.ck.Get(lk.lockname)
	err := lk.ck.Put(lk.lockname, "available", version)
	if err == rpc.OK {
	    // Successfully released the lock
	    return
	}
}
