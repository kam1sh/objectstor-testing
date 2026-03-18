package seaweed_test

import (
	"encoding/hex"
	"fmt"
	"math"
	testsdk "objstor-testcases"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

var bucket = "monitorsoft"

func TestStopZone(t *testing.T) {
	helper := CreateCluster(t)
	check := require.New(t)
	client := helper.CreateBucket(bucket)
	helper.log.WithTime("bucket created, uploading 1000 files")
	queue := make(chan *testsdk.UploadResult)
	var wg sync.WaitGroup
	wg.Go(func() {
		// читаем из третьей ноды
		reader := helper.Client(3)
		for obj := range queue {
			hash, err := reader.ObjectHash(t.Context(), obj.Bucket, obj.Key)
			if assert.NoError(t, err) {
				expected := hex.EncodeToString(obj.Sha3Sum)
				actual := hex.EncodeToString(hash)
				assert.Equal(t, expected, actual, "downloaded hash mismatch")
			} else {
				helper.log.WithTime(fmt.Sprintf("error during getting uploaded object %v", obj.Key))
			}
		}
	})
	wg.Go(func() {
		defer close(queue)
		limiter := rate.NewLimiter(rate.Every(40*time.Millisecond), 1)
		for i := 0; i < 1000; i++ {
			err := limiter.Wait(t.Context())
			check.NoError(err)
			result, err := client.UploadChecksum(t.Context(), bucket, 8192)
			check.NoError(err)
			queue <- result
		}
	})
	time.Sleep(20 * time.Second)
	helper.Cluster.Stack.KillOne(t.Context(), "seaweed-2")
	helper.log.WithTime("killed node 2")
	time.Sleep(15 * time.Second)
	err := helper.Cluster.Stack.Start(t.Context())
	check.NoError(err)
	helper.log.WithTime("added back node")
	wg.Wait()
	helper.log.WithTime("finished upload")
}

func TestMultipartBreak(t *testing.T) {
	helper := CreateCluster(t)
	check := require.New(t)
	client := helper.CreateBucket(bucket)
	err := client.SetBucketPolicy(t.Context(), bucket, 1)
	check.NoError(err)
	key := fmt.Sprintf("%s/multipart/content", bucket)
	size := math.Pow(2, 30) * 4
	count := int(size / 131072)
	var wg sync.WaitGroup
	wg.Go(func() {
		limiter := rate.NewLimiter(rate.Every(167*time.Millisecond), 1)
		client.UploadMultipart(
			t.Context(),
			bucket,
			key,
			testsdk.MultipartSettings{
				BufferSize: 131072,
				Count:      count,
				Limiter:    limiter,
			},
		)
	})
	time.Sleep(60 * time.Second)
	helper.log.WithTime("killing node with uploading")
	helper.Cluster.Stack.KillOne(t.Context(), "seaweed-1")
	time.Sleep(30 * time.Second)
	err = helper.Cluster.Stack.Start(t.Context())
	check.NoError(err)
	helper.log.WithTime("added back node")
	wg.Wait()
	helper.log.WithTime("test finished")
}

func TestNetworkDelay(t *testing.T) {
	helper := CreateCluster(t)
	check := require.New(t)
	client := helper.CreateBucket(bucket)
	mib := 2048
	threads := 8
	size := int(math.Pow(2, 20)) * mib
	chunkSize := 256 * 1024
	loopCount := size / (chunkSize * threads)
	helper.log.WithTime(fmt.Sprintf("uploading %v MiB in parallel", mib))
	start := time.Now()
	var current atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < threads; i++ {
		wg.Go(func() {
			for i := 0; i < loopCount; i++ {
				_, err := client.UploadDummy(t.Context(), bucket, chunkSize)
				check.NoError(err)
				current.Add(int64(chunkSize))
			}
		})
	}
	time.Sleep(10 * time.Second)
	elapsed := time.Since(start).Seconds()
	speed := float64(current.Load()) / elapsed
	helper.log.Colored("current speed %.2f MiB/s", speed/float64(1048576))
	helper.log.WithTime("injecting delay=100ms")
	rule := testsdk.NewNetRule()
	rule.DelayMillis = 100
	helper.Cluster.Stack.InjectRule(t.Context(), "seaweed-2", rule)
	// helper.Cluster.Stack.InjectRule(t.Context(), "seaweed-3", rule)
	start = time.Now()
	current.Store(0)
	wg.Wait()
	elapsed = time.Since(start).Seconds()
	speed = float64(current.Load()) / elapsed
	helper.log.WithTime("upload finished")
	helper.log.Colored("speed %.2f MiB/s", speed/float64(1048576))
	text := helper.SeaweedShell([]byte("volume.list; cluster.status\n"))
	helper.log.Colored("cluster status list:\n%v", text)
	helper.Cluster.Stack.ClearRules(t.Context(), "seaweed-2")
	time.Sleep(1 * time.Second)
	text = helper.SeaweedShell([]byte("volume.list; cluster.status\n"))
	helper.log.Colored("cluster status after removing delay:\n%v", text)
}

func TestPacketLoss(t *testing.T) {
	helper := CreateCluster(t)
	check := require.New(t)
	client := helper.CreateBucket(bucket)
	mib := 2048
	threads := 8
	size := int(math.Pow(2, 20)) * mib
	chunkSize := 256 * 1024
	loopCount := size / (chunkSize * threads)
	helper.log.WithTime(fmt.Sprintf("uploading %v MiB in parallel", mib))
	start := time.Now()
	var current atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < threads; i++ {
		wg.Go(func() {
			for i := 0; i < loopCount; i++ {
				_, err := client.UploadDummy(t.Context(), bucket, chunkSize)
				check.NoError(err)
				current.Add(int64(chunkSize))
			}
		})
	}
	time.Sleep(20 * time.Second)
	elapsed := time.Since(start).Seconds()
	speed := float64(current.Load()) / elapsed
	helper.log.Colored("current speed %.2f MiB/s", speed/float64(1048576))
	helper.log.WithTime("injecting loss=2%")
	rule := testsdk.NewNetRule()
	rule.LossPercent = 2
	helper.Cluster.Stack.InjectRule(t.Context(), "seaweed-2", rule)
	// helper.Cluster.Stack.InjectRule(t.Context(), "seaweed-3", rule)
	start = time.Now()
	current.Store(0)
	wg.Wait()
	elapsed = time.Since(start).Seconds()
	speed = float64(current.Load()) / elapsed
	helper.log.WithTime("upload finished")
	helper.log.Colored("speed %.2f MiB/s", speed/float64(1048576))
	text := helper.SeaweedShell([]byte("volume.list; cluster.status\n"))
	helper.log.Colored("cluster status list:\n%v", text)
	helper.Cluster.Stack.ClearRules(t.Context(), "seaweed-2")
	time.Sleep(1 * time.Second)
	text = helper.SeaweedShell([]byte("volume.list; cluster.status\n"))
	helper.log.Colored("cluster status after removing loss:\n%v", text)
}

func TestPacketReorder(t *testing.T) {
	helper := CreateCluster(t)
	check := require.New(t)
	client := helper.CreateBucket(bucket)
	mib := 2048
	threads := 8
	size := int(math.Pow(2, 20)) * mib
	chunkSize := 256 * 1024
	loopCount := size / (chunkSize * threads)
	helper.log.WithTime(fmt.Sprintf("uploading %v MiB in parallel", mib))
	start := time.Now()
	var current atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < threads; i++ {
		wg.Go(func() {
			for i := 0; i < loopCount; i++ {
				_, err := client.UploadDummy(t.Context(), bucket, chunkSize)
				check.NoError(err)
				current.Add(int64(chunkSize))
			}
		})
	}
	time.Sleep(20 * time.Second)
	elapsed := time.Since(start).Seconds()
	speed := float64(current.Load()) / elapsed
	helper.log.Colored("current speed %.2f MiB/s", speed/float64(1048576))
	helper.log.WithTime("injecting reorder=2%")
	rule := testsdk.NewNetRule()
	rule.ReorderPercent = 2
	rule.DelayMillis = 100
	helper.Cluster.Stack.InjectRule(t.Context(), "seaweed-2", rule)
	// helper.Cluster.Stack.InjectRule(t.Context(), "seaweed-3", rule)
	start = time.Now()
	current.Store(0)
	wg.Wait()
	elapsed = time.Since(start).Seconds()
	speed = float64(current.Load()) / elapsed
	helper.log.WithTime("upload finished")
	helper.log.Colored("speed %.2f MiB/s", speed/float64(1048576))
	text := helper.SeaweedShell([]byte("volume.list; cluster.status\n"))
	helper.log.Colored("cluster status list:\n%v", text)
	helper.Cluster.Stack.ClearRules(t.Context(), "seaweed-2")
	time.Sleep(3 * time.Second)
	text = helper.SeaweedShell([]byte("volume.list; cluster.status\n"))
	helper.log.Colored("cluster status in 3s after removing reorder:\n%v", text)
}

func TestReplication(t *testing.T) {
	helper := CreateCluster(t)
	helper.ClusterStatus()
	check := require.New(t)
	client := helper.CreateBucket(bucket)
	size := 256
	done := make(chan struct{})
	var monitor sync.WaitGroup
	monitor.Go(func() {
		ticker := time.NewTicker(1 * time.Second)
		for {
			helper.log.WithTime("cluster stats:")
			helper.ClusterStats()
			select {
			case <-t.Context().Done():
				return
			case <-done:
				return
			case <-ticker.C:
			}
		}
	})
	helper.log.WithTime("uploading file")
	go func() {
		time.Sleep(2 * time.Second)
		helper.log.WithTime("killing node 2")
		helper.Cluster.Stack.KillOne(t.Context(), "seaweed-2")
	}()
	key := fmt.Sprintf("%s/multipart/content", bucket)
	err := client.UploadMultipart(
		t.Context(),
		bucket,
		key,
		testsdk.MultipartSettings{
			BufferSize: 5 * 1048576,
			Count:      size,
		},
	)
	check.NoError(err)
	err = helper.Cluster.Stack.Start(t.Context())
	check.NoError(err)
	helper.log.WithTime("file uploaded, node added back")
	time.Sleep(5 * time.Second)
	helper.log.WithTime("running check disk...")
	helper.SeaweedShell([]byte(
		"lock; volume.check.disk -apply; unlock\n",
	))

	// helper.SeaweedShell([]byte(
	// 	"lock; volume.balance -apply -collection monitorsoft; unlock\n",
	// ))
	close(done)
	helper.log.WithTime("check disk done, stats:")
	helper.ClusterStats()
	monitor.Wait()
}
