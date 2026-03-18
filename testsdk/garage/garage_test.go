package garage_test

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	testsdk "objstor-testcases"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fatih/color"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func TestStopZone(t *testing.T) {
	log := &TestLogger{
		T: t, Color: color.New(color.FgYellow),
	}
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "2G")
	bucket := helper.SetupCluster()
	log.WithTime(fmt.Sprintf("bucket '%s' created, uploading 1000 files", bucket.BucketName))
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
	// очередь из метаданных загруженных объектов
	queue := make(chan *testsdk.UploadResult)
	var wg sync.WaitGroup
	// горутина читающая объекты и сверяющая чексуммы
	wg.Go(func() {
		for obj := range queue {
			hash, err := client.ObjectHash(t.Context(), obj.Bucket, obj.Key)
			assert.NoError(t, err)
			expected := hex.EncodeToString(obj.Sha3Sum)
			actual := hex.EncodeToString(hash)
			assert.Equal(t, expected, actual, "downloaded hash mismatch")
		}
	})
	// Горутина загружающая объекты
	wg.Go(func() {
		defer close(queue)
		// ограничиваем скорость загрузки, чтобы успевать внедрять ошибки на кластере
		// 6 загрузок в секунду = 360 в минуту = 2.5 минуты общая длительность теста
		limiter := rate.NewLimiter(rate.Every(167*time.Millisecond), 1)
		for i := 0; i < 1000; i++ {
			err := limiter.Wait(t.Context())
			helper.CheckErr(err)
			ctx, cancel := context.WithTimeout(t.Context(), 1 * time.Second)
			res, err := client.UploadChecksum(ctx, bucket.BucketName, 4096)
			cancel()
			helper.CheckErr(err)
			queue <- res
		}
	})
	time.Sleep(30 * time.Second)
	helper.KillNode(1)
	log.WithTime("killed one of the nodes")
	time.Sleep(15 * time.Second)
	err = helper.stack.Start(t.Context())
	helper.CheckErr(err)
	log.WithTime("added back node")
	wg.Wait()
	log.WithTime("finished upload")
}

func TestMultipartBreak(t *testing.T) {
	log := &TestLogger{
		T: t, Color: color.New(color.FgYellow),
	}
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "10G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
	err = client.SetBucketPolicy(t.Context(), bucket.BucketName, 1)
	helper.CheckErr(err)
	key := fmt.Sprintf("%s/multipart/content", bucket.BucketName)
	size := math.Pow(2, 30) * 4
	count := int(size / 131072)
	var wg sync.WaitGroup
	wg.Go(func() {
		limiter := rate.NewLimiter(rate.Every(167*time.Millisecond), 1)
		client.UploadMultipart(
			t.Context(),
			bucket.BucketName,
			key,
			testsdk.MultipartSettings{
				BufferSize: 131072,
				Count:      count,
				Limiter:    limiter,
			},
		)
	})
	time.Sleep(60 * time.Second)
	log.WithTime("killing one of nodes")
	helper.KillNode(0)
	time.Sleep(30 * time.Second)
	err = helper.stack.Start(t.Context())
	helper.CheckErr(err)
	log.WithTime("added back node")
	wg.Wait()
	log.WithTime("test finished")
}

func TestInodesCount(t *testing.T) {
	log := &TestLogger{
		T: t, Color: color.New(color.FgYellow),
	}
	check := require.New(t)
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "2G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	check.NoError(err)
	inodes, metadata := helper.InodeCount()
	log.Colored("file count: %v (metadata: %v), uploading 10k files", inodes, metadata)
	queue := make(chan bool, 512)
	uploader := func() {
		for _ = range queue {
			_, err := client.UploadDummy(t.Context(), bucket.BucketName, 4096)
			check.NoError(err)
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(queue)
		for _ = range 10000 {
			queue <- true
		}
	})
	for i := 0; i < 8; i++ {
		wg.Go(uploader)
	}
	wg.Wait()
	inodes, metadata = helper.InodeCount()
	log.Colored("file count after upload 10k files: %v (metadata: %v)", inodes, metadata)
}

func TestFileSizeOverhead(t *testing.T) {
	log := &TestLogger{
		T: t, Color: color.New(color.FgYellow),
	}
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "4G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
	log.Colored("disk usage:\n%v", helper.DiskUsage())
	log.Colored("uploading many files")
	queue := make(chan bool, 128)
	uploader := func() {
		for _ = range queue {
			_, err := client.UploadDummy(t.Context(), bucket.BucketName, 262144)
			helper.CheckErr(err)
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(queue)
		for i := 0; i < 12000; i++ {
			queue <- true
		}
	})
	for i := 0; i < 8; i++ {
		wg.Go(uploader)
	}
	wg.Wait()
	log.Colored("disk usage after uploading 12000 files:\n%v", helper.DiskUsage())
}

func TestMultipartInodes(t *testing.T) {
	log := &TestLogger{
		T: t, Color: color.New(color.FgYellow),
	}
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "10G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
	inodes, metadata := helper.InodeCount()
	log.Colored("file count: %v (metadata: %v), uploading multipart", inodes, metadata)
	key := fmt.Sprintf("%s/multipart/content", bucket.BucketName)
	err = client.UploadMultipart(
		t.Context(),
		bucket.BucketName,
		key,
		testsdk.MultipartSettings{
			BufferSize: 131072,
			Count:      1000,
			BeforeComplete: func() {
				inodes, metadata = helper.InodeCount()
				log.Colored("file count: %v (metadata: %v), completing multipart", inodes, metadata)
			},
		},
	)
	helper.CheckErr(err)
	inodes, metadata = helper.InodeCount()
	log.Colored("file count: %v (metadata: %v), multipart completed", inodes, metadata)
	log.Colored("multipart finished, waiting for minute to finish background processes")
	time.Sleep(1 * time.Minute)
	inodes, metadata = helper.InodeCount()
	log.Colored("file count: %v (metadata: %v), test done", inodes, metadata)
}

func TestUploadSpeed(t *testing.T) {
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "10G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
	mib := 2048
	threads := 8
	size := int(math.Pow(2, 20)) * mib
	chunkSize := 256 * 1024
	loopCount := size / (chunkSize * threads)
	helper.log.WithTime(fmt.Sprintf("uploading %v MiB in parallel", mib))
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < threads; i++ {
		wg.Go(func() {
			for i := 0; i < loopCount; i++ {
				_, err := client.UploadDummy(t.Context(), bucket.BucketName, chunkSize)
				helper.CheckErr(err)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	helper.log.WithTime(fmt.Sprintf("upload finished, speed %.2f MiB/s", float64(mib)/elapsed))
}

func TestNetworkDelay(t *testing.T) {
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "10G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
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
				_, err := client.UploadDummy(t.Context(), bucket.BucketName, chunkSize)
				helper.CheckErr(err)
				current.Add(int64(chunkSize))
				// симулируем загрузку файла
				// _, err = client.ObjectHash(t.Context(), bucket.BucketName, key)
				// helper.CheckErr(err)
			}
		})
	}
	time.Sleep(5 * time.Second)
	elapsed := time.Since(start).Seconds()
	speed := float64(current.Load()) / elapsed
	helper.log.Colored("current speed %.2f MiB/s", speed/float64(1048576))
	helper.log.Colored("injecting delay=100ms")
	rule := testsdk.NewNetRule()
	rule.DelayMillis = 100
	// helper.SetNetRule(0, rule)
	helper.SetNetRule(1, rule)
	// helper.SetNetRule(2, rule)
	start = time.Now()
	current.Store(0)
	wg.Wait()
	elapsed = time.Since(start).Seconds()
	speed = float64(current.Load()) / elapsed
	helper.log.Colored("upload finished, speed %.2f MiB/s", speed/float64(1048576))
	inodes, metadata := helper.InodeCount()
	helper.log.Colored("file count: %v (metadata: %v)", inodes, metadata)
	helper.ClearRules(1)
	time.Sleep(1 * time.Second)
	inodes, metadata = helper.InodeCount()
	helper.log.Colored("file count after removing delay: %v (metadata: %v)", inodes, metadata)
}

func TestReplication(t *testing.T) {
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "2G")
	bucket := helper.SetupCluster()
	size := 512
	var monitor sync.WaitGroup
	monitor.Go(func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		for {
			inodes, metadata := helper.InodeCountVolume("garaged2-data")
			helper.log.Colored("file count: %v (metadata: %v)", inodes, metadata)
			if inodes >= size {
				return
			}
			select {
			case <-t.Context().Done():
				return
			case <-ticker.C:
			}
		}
	})
	helper.log.WithTime("uploading 512 MiB in a broken cluster")
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
	go func() {
		time.Sleep(2 * time.Second)
		helper.KillNode(1)
	}()
	key := fmt.Sprintf("%s/multipart/content", bucket.BucketName)
	err = client.UploadMultipart(
		t.Context(),
		bucket.BucketName,
		key,
		testsdk.MultipartSettings{
			BufferSize: 1048576,
			Count:      size,
		},
	)
	helper.CheckErr(err)
	err = helper.stack.Start(t.Context())
	helper.CheckErr(err)
	helper.log.WithTime("node added back")
	time.Sleep(15 * time.Second)
	helper.RunRepair()
	start := time.Now()
	monitor.Wait()
	elapsed := time.Since(start).Seconds()
	speed := float64(size) / elapsed
	helper.log.Colored("restore speed: %.2f MiB/s", speed)
}

func TestPacketLoss(t *testing.T) {
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "10G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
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
				_, err := client.UploadDummy(t.Context(), bucket.BucketName, chunkSize)
				helper.CheckErr(err)
				current.Add(int64(chunkSize))
			}
		})
	}
	time.Sleep(5 * time.Second)
	elapsed := time.Since(start).Seconds()
	speed := float64(current.Load()) / elapsed
	helper.log.Colored("current speed %.2f MiB/s", speed/float64(1048576))
	helper.log.Colored("injecting loss=2%%")
	rule := testsdk.NewNetRule()
	rule.LossPercent = 2
	helper.SetNetRule(1, rule)
	// helper.SetNetRule(2, rule)
	start = time.Now()
	current.Store(0)
	wg.Wait()
	elapsed = time.Since(start).Seconds()
	speed = float64(current.Load()) / elapsed
	helper.log.Colored("upload finished, speed %.2f MiB/s", speed/float64(1048576))
	inodes, metadata := helper.InodeCount()
	helper.log.Colored("file count: %v (metadata: %v)", inodes, metadata)
	helper.ClearRules(1)
	time.Sleep(1 * time.Second)
	inodes, metadata = helper.InodeCount()
	helper.log.Colored("file count after removing rule: %v (metadata: %v)", inodes, metadata)
}

func TestPacketReorder(t *testing.T) {
	helper := CreateGarage(t, []string{"dc1", "dc2", "dc3"}, "lmdb", "10G")
	bucket := helper.SetupCluster()
	client, err := testsdk.NewGarageClient(bucket.AccessKey, bucket.SecretKey)
	helper.CheckErr(err)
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
				_, err := client.UploadDummy(t.Context(), bucket.BucketName, chunkSize)
				helper.CheckErr(err)
				current.Add(int64(chunkSize))
			}
		})
	}
	time.Sleep(5 * time.Second)
	elapsed := time.Since(start).Seconds()
	speed := float64(current.Load()) / elapsed
	helper.log.Colored("current speed %.2f MiB/s", speed/float64(1048576))
	helper.log.Colored("injecting reorder=2%%")
	rule := testsdk.NewNetRule()
	rule.DelayMillis = 100
	rule.ReorderPercent = 2
	helper.SetNetRule(1, rule)
	// helper.SetNetRule(2, rule)
	start = time.Now()
	current.Store(0)
	wg.Wait()
	elapsed = time.Since(start).Seconds()
	speed = float64(current.Load()) / elapsed
	helper.log.Colored("upload finished, speed %.2f MiB/s", speed/float64(1048576))
	inodes, metadata := helper.InodeCount()
	helper.log.Colored("file count: %v (metadata: %v)", inodes, metadata)
	helper.ClearRules(1)
	time.Sleep(1 * time.Second)
	inodes, metadata = helper.InodeCount()
	helper.log.Colored("file count after removing rule: %v (metadata: %v)", inodes, metadata)
}
