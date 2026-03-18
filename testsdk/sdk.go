package testsdk

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path"
	"strings"
)

type Logger interface {
	Println(args ...any)
}

type NetRule struct {
	DelayMillis    int
	RateOutbound   string
	LossPercent    int
	ReorderPercent int
}

func NewNetRule() NetRule {
	return NetRule{
		DelayMillis:    0,
		RateOutbound:   "",
		LossPercent:    0,
		ReorderPercent: 0,
	}
}

type ComposeStack struct {
	Project    string
	executable string
}

type ContainerInfo struct {
	Name    string
	ID      string
	State   string
	Address string
}

func NewCompose(dir string) (ComposeStack, error) {
	stack := ComposeStack{
		Project: path.Join(dir),
	}
	var err error
	stack.executable, err = exec.LookPath("docker")
	if err != nil {
		return stack, fmt.Errorf("docker not installed: %w", err)
	}
	return stack, nil
}

func (s ComposeStack) Start(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, s.executable, "compose", "up", "-d")
	cmd.Dir = s.Project
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("start containers error: %w\noutput: %s", err, string(output))
	}
	return nil
}

type StartOptions struct {
	Labels map[string]string
}

func (s ComposeStack) StartOne(ctx context.Context, name string, opts StartOptions) error {
	args := make([]string, 0)
	args = append(args, "compose", "run", "-d")
	if opts.Labels != nil {
		for name, val := range opts.Labels {
			args = append(args, "--label", fmt.Sprintf("%s=%s", name, val))
		}
	}
	cmd := exec.CommandContext(ctx, s.executable, args...)
	cmd.Dir = s.Project
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("start container error: %w\noutput: %s", err, string(output))
	}
	return nil
}

func (s ComposeStack) Stop(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, s.executable, "compose", "stop")
	cmd.Dir = s.Project
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("stop containers error: %w\noutput: %s", err, string(output))
	}
	return nil
}

func (s ComposeStack) KillOne(ctx context.Context, name string) error {
	cmd := exec.CommandContext(ctx, s.executable, "compose", "kill", name)
	cmd.Dir = s.Project
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kill container error: %w\noutput: %s", err, string(output))
	}
	return nil
}

func (s ComposeStack) Prune(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, s.executable, "compose", "down", "--volumes")
	cmd.Dir = s.Project
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("remove containers error: %w\noutput: %s", err, string(output))
	}
	return nil
}

func (s *ComposeStack) Info(ctx context.Context) (map[string]*ContainerInfo, error) {
	conts := make(map[string]*ContainerInfo)
	args := []string{"compose", "ps", "-a", "--format", "json"}
	cmd := exec.CommandContext(ctx, s.executable, args...)
	cmd.Dir = s.Project
	result, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}
	ids := make([]string, 0)
	scanner := bufio.NewScanner(bytes.NewReader(result))
	for scanner.Scan() {
		line := scanner.Bytes()
		var msg map[string]any
		err = json.Unmarshal(line, &msg)
		if err != nil {
			return nil, fmt.Errorf("parse compose ps output: %w", err)
		}
		cont := &ContainerInfo{
			Name:  msg["Name"].(string),
			ID:    msg["ID"].(string),
			State: msg["State"].(string),
		}
		conts[cont.Name] = cont
		ids = append(ids, cont.ID)
	}
	args = []string{"inspect"}
	args = append(args, ids...)
	cmd = exec.CommandContext(ctx, s.executable, args...)
	result, err = cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("inspect containers: %w", err)
	}
	var msgs []map[string]any
	err = json.Unmarshal(result, &msgs)
	if err != nil {
		return nil, fmt.Errorf("parse inspect json: %w", err)
	}
	for _, msg := range msgs {
		contName := strings.TrimPrefix(msg["Name"].(string), "/")
		net := msg["NetworkSettings"].(map[string]any)["Networks"].(map[string]any)
		addr := ""
		for _, it := range net {
			addr = it.(map[string]any)["IPAddress"].(string)
		}
		conts[contName].Address = addr
	}
	return conts, nil
}

func (s ComposeStack) Exec(ctx context.Context, name string, command []string) (string, error) {
	args := []string{"compose", "exec", name}
	args = append(args, command...)
	cmd := exec.CommandContext(ctx, s.executable, args...)
	cmd.Dir = s.Project
	result, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("exec error: %w\noutput: %s", err, string(result))
	}
	return string(result), nil
}

func (s ComposeStack) ExecStdin(ctx context.Context, name string, command []string, input []byte) (string, error) {
	args := []string{"compose", "exec", "-i", name}
	args = append(args, command...)
	cmd := exec.CommandContext(ctx, s.executable, args...)
	cmd.Dir = s.Project
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stdin = bytes.NewReader(input)
	err := cmd.Run()
	if err != nil {
		return "", fmt.Errorf("exec compose: %w", err)
	}
	return string(stdout.String()), nil
}

func (s ComposeStack) InjectRule(ctx context.Context, name string, rule NetRule) error {
	args := []string{"inspect", "-f", "{{.State.Pid}}", name}
	cmd := exec.CommandContext(ctx, s.executable, args...)
	result, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("get container pid: %w", err)
	}
	pid := strings.TrimSpace(string(result))
	args = []string{"-t", pid, "-n", "tcset", "eth0"}
	if rule.DelayMillis > 0 {
		args = append(args, "--delay", fmt.Sprintf("%vms", rule.DelayMillis))
	}
	if rule.RateOutbound != "" {
		args = append(args, "--rate", rule.RateOutbound)
	}
	if rule.LossPercent > 0 {
		args = append(args, "--loss", fmt.Sprintf("%v%%", rule.LossPercent))
	}
	if rule.ReorderPercent > 0 {
		args = append(args, "--reordering", fmt.Sprintf("%v%%", rule.ReorderPercent))
	}
	cmd = exec.CommandContext(ctx, "nsenter", args...)
	err = cmd.Run()
	if err != nil {
		return fmt.Errorf("run tcset: %w", err)
	}
	return nil
}

func (s ComposeStack) ClearRules(ctx context.Context, name string) error {
	args := []string{"inspect", "-f", "{{.State.Pid}}", name}
	cmd := exec.CommandContext(ctx, s.executable, args...)
	result, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("get container pid: %w", err)
	}
	pid := strings.TrimSpace(string(result))
	args = []string{"-t", pid, "-n", "tcdel", "eth0"}
	cmd = exec.CommandContext(ctx, "nsenter", args...)
	err = cmd.Run()
	if err != nil {
		return fmt.Errorf("run tcdel: %w", err)
	}
	return nil
}
