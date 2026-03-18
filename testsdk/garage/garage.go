package garage

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"html/template"
	testsdk "objstor-testcases"
	"os"
	"path"
	"slices"
	"strings"
	"time"
)

type GarageSettings struct {
	Engine       string
	Replicas     int
	RpcSecret    string
	AdminToken   string
	MetricsToken string
	Host         string
}

func (s *GarageSettings) RandomSecrets() error {
	arr := make([]byte, 32)
	_, err := rand.Read(arr)
	if err != nil {
		return fmt.Errorf("random token: %w", err)
	}
	s.RpcSecret = hex.EncodeToString(arr)
	s.AdminToken = base64.RawStdEncoding.EncodeToString(arr)[:32]
	s.MetricsToken = s.AdminToken
	return nil
}

func (s GarageSettings) Template(dir string) error {
	tpl, err := template.ParseFiles(path.Join(dir, "garage.toml.tpl"))
	if err != nil {
		return fmt.Errorf("parse template: %w", err)
	}
	pth := path.Join(dir, fmt.Sprintf("%s.toml", s.Host))
	file, err := os.Create(pth)
	if err != nil {
		return fmt.Errorf("open %s: %w", pth, err)
	}
	defer file.Close()
	return tpl.Execute(file, s)
}

type GarageNode struct {
	ID        string
	FullID    string
	Name      string
	Zone      string
	Capacity  string
	Settings  GarageSettings
	Container *testsdk.ContainerInfo
}

type GarageCluster struct {
	Stack  testsdk.ComposeStack
	Nodes  []GarageNode
	Logger testsdk.Logger
}

func (c *GarageCluster) SetSettings(s GarageSettings, path string) error {
	err := s.RandomSecrets()
	if err != nil {
		return fmt.Errorf("set rangom secrets: %w", err)
	}
	for _, node := range c.Nodes {
		settings := s
		settings.Host = node.Name
		err = settings.Template(path)
		if err != nil {
			return fmt.Errorf("template %s config: %w", node.Name, err)
		}
		node.Settings = settings
	}
	return nil
}

func (c *GarageCluster) Command(ctx context.Context, node GarageNode, args []string) (string, error) {
	cmd := []string{"/garage"}
	cmd = append(cmd, args...)
	output, err := c.Stack.Exec(ctx, node.Container.Name, cmd)
	if err != nil {
		return "", fmt.Errorf("exec garage command: %w\noutput: %s", err, output)
	}
	return output, nil
}

func (c *GarageCluster) Refresh(ctx context.Context) error {
	infos, err := c.Stack.Info(ctx)
	if err != nil {
		return fmt.Errorf("query stack: %w", err)
	}
	for name, item := range infos {
		i := slices.IndexFunc(c.Nodes, func(x GarageNode) bool { return x.Name == name })
		c.Logger.Println(name, "container state:", item.State)
		if i == -1 {
			continue
		}
		text, err := c.Stack.Exec(ctx, name, []string{"/garage", "status"})
		if err != nil {
			return fmt.Errorf("query %s garage: %w\noutput: %s", name, err, text)
		}
		c.Logger.Println(name, "status:", text)
		c.Nodes[i].Container = item
		text, err = c.Stack.Exec(ctx, name, []string{"/garage", "node", "id", "-q"})
		if err != nil {
			return fmt.Errorf("query %s garage id: %w\noutput: %s", name, err, text)
		}
		c.Nodes[i].FullID = strings.TrimSpace(text)
		c.Nodes[i].ID = strings.Split(text, "@")[0]
	}
	return nil
}

func (c GarageCluster) ConnectNodes(ctx context.Context) error {
	for _, node := range c.Nodes[1:] {
		_, err := c.Command(ctx, c.Nodes[0], []string{"node", "connect", node.FullID})
		if err != nil {
			return fmt.Errorf("connect node: %w", err)
		}
	}
	return nil
}

func (c GarageCluster) SetLayout(ctx context.Context, version int) error {
	for _, node := range c.Nodes {
		cmd := []string{"layout", "assign", "-z", node.Zone, "-c", node.Capacity, node.ID}
		c.Command(ctx, c.Nodes[0], cmd)
	}
	time.Sleep(2 * time.Second)
	_, err := c.Command(ctx, c.Nodes[0], []string{"layout", "apply", "--version", fmt.Sprint(version)})
	if err != nil {
		return fmt.Errorf("apply layout: %w", err)
	}
	return nil
}

func (c GarageCluster) GetLayout(ctx context.Context) (string, error) {
	text, err := c.Command(ctx, c.Nodes[0], []string{"status"})
	if err != nil {
		return "", fmt.Errorf("query status: %w", err)
	}
	return text, nil
}

type BucketCredentials struct {
	BucketName string
	KeyName    string
	AccessKey  string
	SecretKey  string
}

func (c GarageCluster) CreateBucket(ctx context.Context, name string) (*BucketCredentials, error) {
	_, err := c.Command(ctx, c.Nodes[0], []string{"bucket", "create", name})
	if err != nil {
		return nil, fmt.Errorf("create bucket: %w", err)
	}
	creds := BucketCredentials{
		BucketName: name,
		KeyName:    fmt.Sprintf("%s-key", name),
	}
	text, err := c.Command(ctx, c.Nodes[0], []string{"key", "create", creds.KeyName})
	if err != nil {
		return nil, fmt.Errorf("create key: %w", err)
	}
	for line := range strings.Lines(text) {
		if strings.HasPrefix(line, "Key ID:") {
			creds.AccessKey = strings.TrimSpace(strings.TrimPrefix(line, "Key ID:"))
		}
		if strings.HasPrefix(line, "Secret key:") {
			creds.SecretKey = strings.TrimSpace(strings.TrimPrefix(line, "Secret key:"))
		}
	}
	if creds.AccessKey == "" || creds.SecretKey == "" {
		return nil, fmt.Errorf("can't find credentials in response")
	}
	_, err = c.Command(ctx, c.Nodes[0], []string{
		"bucket",
		"allow",
		"--read",
		"--write",
		"--owner",
		name,
		"--key",
		creds.KeyName,
	})
	if err != nil {
		return nil, fmt.Errorf("create policy: %w", err)
	}
	return &creds, nil
}
