package seaweed_test

import (
	"fmt"
	testsdk "objstor-testcases"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fatih/color"
	"github.com/stretchr/testify/require"
)

var base string = "../../seaweed"

type TestLogger struct {
	T     *testing.T
	Color *color.Color
}

func (log TestLogger) Println(args ...any) {
	log.T.Log(args...)
}

func (log TestLogger) Colored(format string, a ...any) {
	var text string
	if log.Color != nil {
		text = log.Color.Sprintf(format, a...)
	} else {
		text = fmt.Sprintf(format, a...)
	}
	log.T.Log(text)
}

func (log TestLogger) WithTime(text string) {
	log.Colored("%s - %s", time.Now().Format("15:04:05.000"), text)
}

type Credentials struct {
	AccessKey string
	SecretKey string
	Bucket    string
}

type Node struct {
	Container *testsdk.ContainerInfo
}

type SeaweedCluster struct {
	Nodes []*Node
	Stack *testsdk.ComposeStack
}

type Helper struct {
	t       *testing.T
	log     *TestLogger
	Cluster *SeaweedCluster
}

func CreateCluster(t *testing.T) *Helper {
	stack, err := testsdk.NewCompose(base)
	require.NoError(t, err)
	helper := &Helper{
		Cluster: &SeaweedCluster{
			Stack: &stack,
		},
		t: t,
		log: &TestLogger{
			T: t, Color: color.New(color.FgGreen),
		},
	}
	color.NoColor = false
	t.Log("Ensuring there is no existing seaweed cluster")
	err = stack.Prune(t.Context())
	require.NoError(t, err)
	t.Log("Creating cluster")
	err = stack.Start(t.Context())
	t.Log("waiting for a healthy cluster")
	time.Sleep(60 * time.Second)
	helper.Refresh()
	return helper
}

func (h *Helper) Refresh() {
	infos, err := h.Cluster.Stack.Info(h.t.Context())
	require.NoError(h.t, err)
	h.Cluster.Nodes = make([]*Node, 0)
	for name, item := range infos {
		h.Cluster.Nodes = append(h.Cluster.Nodes, &Node{
			Container: item,
		})
		h.log.Println(name, "container state:", item.State)
	}
}

func (h *Helper) ClusterStatus() {
	text := h.SeaweedShell([]byte("cluster.status\n"))
	h.log.Println(text)
}

func (h *Helper) ClusterStats() {
	text := h.SeaweedShell([]byte("volume.list\n"))
	lines := strings.Split(text, "\n")
	for _, line := range lines {
		if strings.Contains(line, "DataCenter") {
			h.log.Println(line)
		}
		if strings.Contains(line, "total size:") {
			h.log.Println(line)
		}
	}
}

func (h *Helper) SeaweedShell(command []byte) string {
	first := "seaweed-1"
	text, err := h.Cluster.Stack.ExecStdin(h.t.Context(), first, []string{
		"weed", "shell",
	}, command)
	require.NoError(h.t, err)
	return text
}

func (h *Helper) CreateBucket(name string) *testsdk.Client {
	endpoint := "http://localhost:8334"
	client, err := testsdk.NewClient(endpoint, "development", "seaweedfs")
	require.NoError(h.t, err)
	_, err = client.S3.CreateBucket(h.t.Context(), &s3.CreateBucketInput{
		Bucket: &name,
	})
	require.NoError(h.t, err)
	return client
}

func (h *Helper) Client(node int) *testsdk.Client {
	endpoint := fmt.Sprintf("http://localhost:%v", 8333+node)
	client, err := testsdk.NewClient(endpoint, "development", "seaweedfs")
	require.NoError(h.t, err)
	return client
}

func (h *Helper) InodeCountVolume(vol string) int {
	text := h.alpineShell(
		"find /data -type f | wc -l",
		vol,
	)
	lines := strings.Split(text, "\n")
	count, err := strconv.Atoi(lines[0])
	require.NoError(h.t, err)
	return count
}

func (h *Helper) alpineShell(shell string, volume string) string {
	vol := fmt.Sprintf("seaweed_%s:/data", volume)
	args := []string{
		"run",
		"--rm",
		"-v",
		vol,
		"alpine:3",
		"sh",
		"-c",
		shell,
	}
	docker, err := exec.LookPath("docker")
	require.NoError(h.t, err)
	cmd := exec.CommandContext(h.t.Context(), docker, args...)
	out, err := cmd.Output()
	require.NoError(h.t, err)
	return strings.TrimSpace(string(out))
}
