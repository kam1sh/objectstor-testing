package garage_test

import (
	"fmt"
	testsdk "objstor-testcases"
	"objstor-testcases/garage"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fatih/color"
	"github.com/stretchr/testify/require"
)

var base string = "../../garage"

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

type GarageHelper struct {
	t       *testing.T
	log     *TestLogger
	stack   *testsdk.ComposeStack
	Cluster *garage.GarageCluster
}

func CreateGarage(t *testing.T, zones []string, engine string, capacity string) *GarageHelper {
	stack, err := testsdk.NewCompose(base)
	require.NoError(t, err)
	nodes := make([]garage.GarageNode, len(zones))
	for i, it := range zones {
		nodes[i] = garage.GarageNode{
			Name:     fmt.Sprintf("garaged-%d", i+1),
			Zone:     it,
			Capacity: capacity,
		}
	}
	color.NoColor = false
	helper := &GarageHelper{
		t: t,
		log: &TestLogger{
			T: t, Color: color.New(color.FgYellow),
		},
		stack: &stack,
	}
	helper.log.Println("Ensuring there is no existing garage cluster")
	err = stack.Prune(t.Context())
	require.NoError(t, err)
	helper.log.Println("Creating cluster")
	tpl := garage.GarageSettings{
		Engine:   engine,
		Replicas: len(nodes),
	}
	helper.Cluster = &garage.GarageCluster{
		Stack:  stack,
		Nodes:  nodes,
		Logger: helper.log,
	}
	err = helper.Cluster.SetSettings(tpl, base)
	require.NoError(t, err)
	err = helper.stack.Start(t.Context())
	require.NoError(t, err)
	helper.log.Println("Cluster started")
	t.Log("sleeping for a few seconds")
	time.Sleep(3 * time.Second)
	return helper
}

func (h *GarageHelper) CheckErr(err error) {
	require.NoError(h.t, err)
}

func (h *GarageHelper) SetupCluster() *garage.BucketCredentials {
	h.log.Println("Connecting nodes")
	err := h.Cluster.Refresh(h.t.Context())
	require.NoError(h.t, err)
	err = h.Cluster.ConnectNodes(h.t.Context())
	require.NoError(h.t, err)
	time.Sleep(5 * time.Second)
	h.log.Println("Nodes connected, setting layout")
	err = h.Cluster.SetLayout(h.t.Context(), 1)
	require.NoError(h.t, err)
	h.log.Println("Layout set")
	h.t.Log("delay before next step")
	time.Sleep(1 * time.Second)
	text, err := h.Cluster.GetLayout(h.t.Context())
	require.NoError(h.t, err)
	h.t.Log("cluster status after assignment:\n", text)
	return h.CreateBucket()
}

func (h *GarageHelper) CreateBucket() *garage.BucketCredentials {
	name := "monitorsoft"
	creds, err := h.Cluster.CreateBucket(h.t.Context(), name)
	require.NoError(h.t, err)
	return creds
}

func (h *GarageHelper) KillNode(i int) {
	err := h.stack.KillOne(h.t.Context(), h.Cluster.Nodes[i].Container.Name)
	require.NoError(h.t, err)
}

func (h *GarageHelper) alpineShell(shell string, volume string) string {
	vol := fmt.Sprintf("garage_%s:/data", volume)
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
func (h *GarageHelper) InodeCount() (int, int) {
	return h.InodeCountVolume("garaged1-data")
}

func (h *GarageHelper) InodeCountVolume(vol string) (int, int) {
	text := h.alpineShell(
		"find /data/data -type f | wc -l && find /data/metadata -type f | wc -l",
		vol,
	)
	lines := strings.Split(text, "\n")
	data, err := strconv.Atoi(lines[0])
	require.NoError(h.t, err)
	metadata, err := strconv.Atoi(lines[1])
	require.NoError(h.t, err)
	return data, metadata
}

func (h *GarageHelper) DiskUsage() string {
	return h.DiskUsageVolume("garaged1-data")
}

func (h *GarageHelper) DiskUsageVolume(vol string) string {
	text := h.alpineShell("du -sh /data/data /data/metadata", vol)
	return text
}

func (h *GarageHelper) SetNetRule(idx int, rule testsdk.NetRule) {
	name := h.Cluster.Nodes[idx].Container.Name
	err := h.stack.InjectRule(h.t.Context(), name, rule)
	require.NoError(h.t, err)
}

func (h *GarageHelper) ClearRules(idx int) {
	name := h.Cluster.Nodes[idx].Container.Name
	err := h.stack.ClearRules(h.t.Context(), name)
	require.NoError(h.t, err)
}

func (h *GarageHelper) RunRepair() {
	text, err := h.stack.Exec(h.t.Context(), "garaged-1", []string{
		"/garage",
		"repair",
		"-a",
		"--yes",
		"tables",
	})
	require.NoError(h.t, err)
	h.log.Colored("%s", text)
	time.Sleep(1 * time.Second)
	text, err = h.stack.Exec(h.t.Context(), "garaged-1", []string{
		"/garage",
		"repair",
		"-a",
		"--yes",
		"blocks",
	})
	require.NoError(h.t, err)
	h.log.Colored("%s", text)
}
