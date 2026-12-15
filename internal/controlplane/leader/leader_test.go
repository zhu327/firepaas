package leader

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func testConfig(t *testing.T) *pgx.ConnConfig {
	t.Helper()
	dsn := os.Getenv("FIREPAAS_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set FIREPAAS_TEST_POSTGRES to run leader tests")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSingleLeaderAndHandover(t *testing.T) {
	cfg := testConfig(t)
	key := "firepaas:leader-test"

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	got1, lease1, err := tryAcquire(ctx1, cancel1, cfg, key)
	if err != nil {
		t.Fatal(err)
	}
	if !got1 {
		t.Fatal("instance1 should acquire the free lock")
	}

	// 实例 2 抢不到。
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	got2, _, err := tryAcquire(ctx2, cancel2, cfg, key)
	cancel2()
	if err != nil {
		t.Fatal(err)
	}
	if got2 {
		t.Fatal("instance2 must not acquire while instance1 holds the lock")
	}

	// 实例 1 释放后，等解锁 goroutine 收敛，实例 2 立即可拿到。
	cancel1()
	<-lease1.done
	lease1.release()

	ctx3, cancel3 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel3()
	got3, lease3, err := tryAcquire(ctx3, cancel3, cfg, key)
	if err != nil {
		t.Fatal(err)
	}
	if !got3 {
		t.Fatal("instance2 should acquire after instance1 releases")
	}
	cancel3()
	<-lease3.done
	lease3.release()
}

// 辞任（cancel）本身不得释放锁：只有持有者在 onLeader 返回后 release
// 才放锁。防止心跳失败时旧 leader 尚未退出而新 leader 已抢锁形成双主。
func TestLockHeldUntilReleaseAfterCancel(t *testing.T) {
	cfg := testConfig(t)
	key := "firepaas:leader-test-release-order"

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	got1, lease1, err := tryAcquire(ctx1, cancel1, cfg, key)
	if err != nil {
		t.Fatal(err)
	}
	if !got1 {
		t.Fatal("instance1 should acquire the free lock")
	}

	// 模拟心跳失败辞任：cancel 后心跳 goroutine 退出，但锁仍须持有。
	cancel1()
	<-lease1.done

	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	got2, _, err := tryAcquire(ctx2, cancel2, cfg, key)
	cancel2()
	if err != nil {
		t.Fatal(err)
	}
	if got2 {
		t.Fatal("lock must stay held between cancel and release (onLeader may still run)")
	}

	lease1.release()

	ctx3, cancel3 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel3()
	got3, lease3, err := tryAcquire(ctx3, cancel3, cfg, key)
	if err != nil {
		t.Fatal(err)
	}
	if !got3 {
		t.Fatal("lock should be acquirable after release")
	}
	cancel3()
	<-lease3.done
	lease3.release()
}
