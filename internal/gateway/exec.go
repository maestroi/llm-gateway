package gateway

import (
	"fmt"
	"os/exec"
	"strings"
)

func execSystemctl(args ...string) error {
	if len(args) != 2 || (args[0] != "start" && args[0] != "stop") || strings.ContainsAny(args[1], "/ \t") {
		return fmt.Errorf("refusing systemctl call %v", args)
	}
	cmd := exec.Command("systemctl", append([]string{"--user"}, args...)...)
	return cmd.Run()
}
