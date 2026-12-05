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
	id string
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
	lk.id = kvtest.RandValue(8)
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
	    val, version, err := lk.ck.Get(lk.lockname)
	    if err == rpc.ErrNoKey || (err == rpc.OK && val == "available") {
	        // Lock is free, try to acquire it
			// 注意：如果 Get 返回的是 ErrNoKey，那么返回的 version 就是 0，所以下面的 Put 可以直接传入 version
	        err = lk.ck.Put(lk.lockname, lk.id, version)
	        if err == rpc.OK {
	            return
	        } 
			// 如果 Put 返回的是 ErrVersion，说明有其他客户端在同时尝试获取锁，那么我们就继续循环
			// 如果 Put 返回的是 ErrMaybe，说明我们不确定锁是否被成功获取，那么我们也继续循环
		// 如果 Get 返回的是 ErrOK，但 val 不是 "available"，也不是 lk.id，说明有其他客户端已经获取了锁，那么我们也继续循环
	    } else if err == rpc.OK && val == lk.id {
	        return
	    } else {
	        time.Sleep(time.Millisecond * 100)
		}
	}
}

func (lk *Lock) Release() {
	// Your code here

	for {

		val, version, _ := lk.ck.Get(lk.lockname)
		if val != lk.id || val == "available" {
			// 如果锁已经被其他客户端获取，那么我们就不需要再释放锁了，直接返回
			// 如果锁已经是可用状态，那么我们也不需要再释放锁了，直接返回
			return
		}

		err := lk.ck.Put(lk.lockname, "available", version)
		if err == rpc.OK {
			return
		}
		// 如果 err 是 ErrMaybe 或者 ErrVersion，说明我们不确定锁是否被成功释放，那么我们就继续循环
	}
}
